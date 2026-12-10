# Scalable TAXII Write Processing Specification

## Status

This document records the write-path behavior already implemented in this
repository and the agreed design for durable asynchronous writes.

- Per-batch commits for synchronous TAXII object writes and deletes are
  implemented.
- The durable `async_queue`, worker pool, limits, leases, and cleanup policy are
  implemented.
- Synchronous processing remains the default for backward compatibility.

## Motivation

Large TAXII envelopes can take long enough to process that an intermediary
HTTP proxy times out even though the client, OpenTAXII, and PostgreSQL remain
healthy. Writing heartbeat bytes into a TAXII JSON response is not acceptable:
it risks invalid responses and client incompatibility.

The asynchronous mode must therefore return a standard TAXII status resource
quickly, durably queue the accepted mutation, and process it outside the HTTP
worker pool. Admission must be bounded so a fast producer cannot exhaust the
database or worker pool.

## Goals

- Preserve TAXII response compatibility without streaming padding or
  non-protocol heartbeat data.
- Keep the existing synchronous behavior as the default.
- Preserve strict FIFO ordering within each collection.
- Process different collections concurrently.
- Bound queued work per collection and across the deployment.
- Survive worker and process failures without losing accepted work.
- Preserve PostgreSQL fast paths while retaining functional support for MySQL,
  MariaDB, SQLite, and portable SQLAlchemy backends.
- Remove large successful payloads promptly while retaining useful status
  metadata.

## Non-goals

- The queue does not provide exactly-once execution. It provides durable,
  at-least-once execution backed by idempotent database operations.
- The queue does not make PostgreSQL process writes faster. It provides
  backpressure, protects HTTP workers, and absorbs bounded bursts.
- The queue does not distinguish a TAXII "add" from an "update" request. TAXII
  uses the same object POST operation for new objects and new versions, and one
  envelope may contain both. The internal operation name is `upsert`.

## Configuration

The defaults are:

```yaml
taxii2:
  async_queue:
    enabled: false
    workers: 2
    max_tasks_per_worker: 25
    depth: 16
    max_queued_bytes: 10737418240
    lease_seconds: 900
    renewal_seconds: 180
    poll_interval_seconds: 15
    retry_after_seconds: 60
    max_attempts: 3
    max_retry_delay_seconds: 300
    status_retention_hours: 24
    failure_retention_hours: 168
    max_failure_bytes: 10737418240
```

`workers` is the concurrency of a dedicated queue-worker service. It must not
create worker threads inside every Gunicorn process. Running multiple worker
services is safe; their total process count is the effective deployment-wide
concurrency. Each child exits cleanly after `max_tasks_per_worker` task
attempts and the supervisor replaces it. This returns allocator high-water
memory to the operating system without interrupting an in-progress task.

## Synchronous Mode

Synchronous mode is the default and retains the existing HTTP behavior.

The SQL persistence layer commits each configured write batch independently:

- STIX object upsert batches are committed separately.
- Successful job-detail batches are committed separately.
- Explicit object-delete batches are committed separately.
- Transaction-scoped locks and latest-version pruning are limited to the
  corresponding object batch.

The insertion implementation preserves backend-specific behavior:

- PostgreSQL uses a multi-row `INSERT ... ON CONFLICT DO NOTHING`.
- SQLite uses `ON CONFLICT DO NOTHING`.
- MySQL and MariaDB use `ON DUPLICATE KEY UPDATE`.
- Other databases use a portable existence check and bulk insert fallback.

Configured batch sizes remain important because database parameter and packet
limits differ between platforms.

## Asynchronous HTTP Semantics

When asynchronous mode is enabled, all collection mutations participate in the
same queue and FIFO ordering mechanism. This includes upserts and explicit
deletes; a synchronous delete must not skip ahead of queued writes.

After durable admission, an upsert returns HTTP `202` with a standard pending
TAXII status resource. The HTTP path treats the non-empty request body as an
opaque payload; JSON decoding and per-object STIX validation occur in the
worker. Counts are initially zero and are populated when the worker parses the
envelope. The client can poll the existing status endpoint until the job
becomes complete. No custom fields are added to the wire-format status
resource.

Queued delete endpoints also return a pending `202` in asynchronous mode.
Synchronous mode retains the current delete response behavior.

If collection or global capacity is unavailable, admission returns HTTP `429`
with a TAXII-compatible error response and:

```http
Retry-After: 60
```

The retry interval is configurable. Reads and status requests are never
subject to asynchronous write-queue admission limits.

PostgreSQL collection reads use a server-side cursor in a dedicated
read-only, repeatable-read transaction. For requests with an object ``limit``,
PostgreSQL assembles byte-bounded pages incrementally instead of materializing
the client's entire requested object count. The HTTP response opens the
standard JSON envelope before the first cursor fetch; after the objects determine the page
boundary, the server appends the standard `more` and `next` members. Other
databases use the portable ORM path with the same page budget. The HTTP layer
serializes both paths as a buffered stream rather than constructing one
envelope-sized string; no padding, whitespace keepalives, or non-protocol
fields are inserted. Available JSON data is flushed at least once per second
while objects are being produced, even when it has not reached the 256 KiB
size target. Lazy byte-bounded responses omit the optional TAXII date headers
because their exact values are not available before response headers are
committed.

Explicitly paged object responses contain approximately 25 MiB of encoded
object data by default (configurable as `max_page_bytes`). The requested object
count remains an upper bound. The server stops before an additional object
would exceed the byte budget and supplies `more` and `next`; a single oversized
object is returned by itself so that pagination always advances. A request
without an object ``limit`` always uses unlimited PostgreSQL streaming. Setting
the budget to `0` disables the byte cap on explicitly paged requests.

The default latest-version filter probes the first or last entry in the unique
``(collection_id, id, version)`` index. It does not aggregate every stored
version for each candidate object. Pagination cursors use a row-value
comparison on ``(collection_id, date_added, id)`` so the collection ordering
index can serve the resume boundary directly. The collection identifier is
constant within an objects request and is not added to the external cursor
token.

PostgreSQL object-read transactions disable incremental sort by default. This
is transaction-local and configurable as
`postgresql_disable_incremental_sort`; it prevents a date-only scan plus
incremental sort from displacing the fully ordered collection pagination index
on collections with many historical versions.

PostgreSQL object-read sessions enforce a transaction-local minimum of 900
seconds for `idle_in_transaction_session_timeout` (configurable as
`stream_idle_transaction_timeout_seconds`, with `0` disabling enforcement).
Lower effective database, role, or connection values are raised to this
minimum; higher values are preserved. This prevents an ordinary short idle
timeout from terminating an active stream or byte-bounded page between cursor
fetches while still bounding an abandoned snapshot transaction.
The request-scoped transaction used to resolve the collection and permissions
is closed before the dedicated object-read transaction starts, so it cannot sit
idle at the database default while a page is assembled or streamed.
The cursor fetches 16384 objects per batch by default (configurable as
`stream_objects_batch_size`) to balance cursor round trips against bounded
memory. PostgreSQL returns the indexed identity columns and stored JSON text;
the application joins those fragments without parsing the payload into JSONB
or building a second Python object graph. Portable backends retain the
standard-library JSON encoder path. The HTTP layer coalesces serialized output
into 256-KiB chunks to reduce WSGI and proxy write overhead.
Byte-bounded pages start with a one-row internal keyset query and double
successful batches up to 10 rows by default (configurable as
`page_objects_batch_size`). The queries share one repeatable snapshot, but each
uses its exact small SQL limit, without the ordinary page look-ahead row, so a
client's large object-count limit does not become one blocking database
operation. The first returned object is flushed immediately before the batch
size increases. This also prevents unusually large objects from being fetched
for the client's complete count before the byte budget is evaluated. A page
which exactly fills the requested object count may conservatively report more
results and use the following request to prove that the result set is
exhausted.
Unlimited PostgreSQL streams use first/last probes over the indexed result
ordering for TAXII date-bound headers rather than a full aggregate scan.

## Task Metadata

The durable internal status record contains enough information to identify and
measure an operation without retaining a successful envelope:

- Job identifier
- Operation (`upsert` or `delete`)
- API root and collection identifiers
- Record count
- Logical payload size
- Per-collection sequence number
- Queued, started, and completed timestamps
- Success, failure, and pending counts
- Attempt count and final error summary, when applicable

Per-object success records are not required in asynchronous mode. Counts are
sufficient for the standard TAXII status response and avoid duplicating a large
amount of successful-write data.

## Atomic Admission

The request is authenticated and resolved to a collection before admission.
Admission then performs one database transaction which:

1. Locks or atomically updates the collection-capacity record.
2. Assigns the next FIFO sequence for that collection.
3. Checks the collection depth and global logical-byte limits.
4. Creates the pending TAXII job.
5. Stores the opaque payload and task metadata.
6. Increments collection and global capacity counters.
7. Commits before the server returns `202`.

If either limit would be exceeded, the transaction creates no job or queue
entry and returns `429`.

The authoritative logical payload size is the larger of the request body and
the canonical payload bytes durably stored for processing, not an estimate of
PostgreSQL table, TOAST, WAL, or index usage.

## Capacity Rules

`depth` is enforced per collection and defaults to 16 outstanding tasks. It
includes queued, processing, and retrying tasks. A full collection rejects only
new mutations for that collection.

`max_queued_bytes` is global and defaults to 10 GiB. Reaching it rejects new
mutations for every collection until active queue capacity is released.

Capacity counters are maintained transactionally rather than calculated with a
full queue scan. A periodic reconciliation process verifies them against queue
records and reports any discrepancy.

The logical 10 GiB limit is not a physical disk limit. PostgreSQL WAL, TOAST,
dead tuples, indexes, normalized STIX objects, and replicas require separate
disk monitoring.

## Scheduling and FIFO

FIFO ordering is defined by successful admission order within a collection.
Concurrent HTTP requests obtain their per-collection sequence while updating
the same collection-capacity record, making the order deterministic.

Only one task for a collection may be active at a time. Different collections
may be processed concurrently by the worker pool. If only one collection has
work, additional workers remain available rather than violating FIFO.

After finishing a task, a worker immediately attempts to claim another task.
It enters the idle polling loop only when no eligible work remains.

PostgreSQL workers use:

- `FOR UPDATE SKIP LOCKED` for efficient concurrent claims.
- `LISTEN/NOTIFY` as a low-latency wakeup after admission.
- The 15-second polling interval as a safety net for missed notifications.

Other databases use transactional row locks and the same 15-second polling
fallback. SQLite supports the feature with a single active writer.

## Ownership, Leases, and Fencing

Each claimed task receives an unguessable lease token, owner identifier, and
database-time expiry. The default lease duration is 900 seconds and the worker
renews it at least every 180 seconds or after every completed batch, whichever
comes first.

Every processing batch verifies the fencing token in the same transaction as
its writes and progress checkpoint. A stale worker cannot commit another batch
after losing ownership.

For a database batch, the worker locks the lease record, performs the batch,
updates progress, and renews the lease near transaction completion. A claim by
another worker cannot pass that locked lease record while the batch is still
committing.

Graceful shutdown stops claiming new work after the current task reaches a
terminal state. A hard crash can delay recovery until the 900-second lease
expires.

## Processing and Checkpoints

Workers parse one stored envelope at a time and construct database rows only
for the current configured batch. Raw payload bytes are released immediately
after parsing. Each batch
transaction contains:

1. Lease-token verification and locking.
2. Backend-specific object upsert or delete operations.
3. Latest-version pruning when configured.
4. Status counters and the next-batch checkpoint.
5. Lease renewal.

If the worker crashes after commit, recovery begins at the next checkpoint. If
the transaction rolls back, the same batch is retried. Existing uniqueness
constraints and dialect upsert paths keep replay idempotent.

The task's admission timestamp is used consistently for the job request time
and object `date_added` behavior; delayed processing must not silently redefine
when the server accepted the request.

## Retry and Failure Policy

Transient database and infrastructure failures retry with exponential backoff
up to a configurable maximum delay. A task becomes a terminal failure when its
`max_attempts` processing attempts are exhausted. The existing `attempt_count`
includes ordinary claims and expired-lease recovery attempts; a terminal
recovery claim only fences and finalizes the task and does not increment the
counter beyond the configured limit. Connection loss, serialization failures,
deadlocks, and temporary database unavailability do not immediately turn an
accepted job into a permanent failure.

Deterministic failures which cannot succeed on replay terminate the task,
record an error summary, and release the collection so later FIFO tasks can
continue. Retry attempts and lease recovery remain safe because processing is
at-least-once and batch operations are idempotent.

## Completion and Cleanup

Successful completion uses one transaction to:

1. Mark the TAXII job complete and finalize its counters and timestamps.
2. Delete the large queued payload.
3. Remove or finalize the active queue-control record.
4. Decrement collection depth and global queued-byte counters.
5. Release the collection lease.

The small completed status record remains available for 24 hours, matching the
existing job-retention behavior. Each worker cleans at most three expired
records after completing a task and before each idle wait. The supervisor runs
the same bounded pass on a timer and performs periodic counter reconciliation.
Failure-archive and job cleanup use separate short transactions so status
deletion never holds the admission-capacity lock.

Terminal failure payloads are retained for operator inspection. They must be
removed from active collection depth so a failed task does not permanently
block FIFO processing. They are moved to a separate failure archive. Payloads
and metadata are retained for seven days by default, while payload bytes are
also bounded by a separate 10 GiB logical-byte limit. The oldest archived
payloads are discarded first when the byte bound is reached. Once the retention
window expires, the entire failure record is deleted whether or not its payload
is still present.

Expired processing leases are recovered by normal claims. Periodic maintenance
reconciles capacity counters, expires successful status records, and deletes
failure records whose retention window elapsed.

## Database Portability

Correctness must not depend on `SKIP LOCKED`, advisory locks, or
`LISTEN/NOTIFY`. These are PostgreSQL optimizations over a portable lease and
transactional row-lock protocol.

Portable queue schema types should use SQLAlchemy UUID/GUID compatibility,
UTC timestamps, integer counters, strings for state, and `LargeBinary` or text
for opaque payloads. PostgreSQL TOAST may transparently move and compress large
values without requiring the PostgreSQL large-object API or a PostgreSQL-only
column type.

PostgreSQL object-level advisory locks and `ON CONFLICT` inserts remain in use.
MySQL/MariaDB and SQLite retain their existing dialect paths. Unsupported or
custom persistence backends must fail clearly at startup when asynchronous mode
is enabled rather than silently falling back to unsafe behavior.

## Worker Deployment

Workers run through a dedicated command and process pool, separate from
Gunicorn. The same application image can be used for the web and worker
services, but enabling asynchronous mode requires at least one worker service.

The worker pool defaults to two processes and is configurable. Child processes
are recycled after 25 task attempts by default; deployments may override this
with `max_tasks_per_worker` or the worker CLI option. Operators must
size database connection pools for web traffic and worker concurrency. Adding
CPU cores helps only until PostgreSQL I/O, locks, or connection capacity become
the bottleneck.

## Observability

At minimum, the implementation exposes or logs:

- Outstanding tasks and logical bytes globally and by collection
- Oldest queued-task age
- Active worker and lease counts
- Lease expirations and recoveries
- Processing duration and throughput
- Retry counts and backoff reason
- Terminal failures and retained failure-payload bytes
- Admission rejections by collection-depth or global-byte limit
- Capacity reconciliation failures

Alerts should distinguish a healthy temporary burst from a queue whose oldest
task age is continually increasing.

## Compatibility and Rollout

Synchronous mode remains enabled unless `taxii2.async_queue.enabled` is
explicitly set. This permits schema deployment, worker rollout, and production
validation without changing existing endpoint behavior.

Database changes are delivered as ordered, versioned migrations. Operators run
`opentaxii-db-upgrade` once before starting the new web and worker processes.
`opentaxii-db-upgrade --check` is read-only and can be used as a deployment
gate. Application processes validate the recorded component version and fail
with an actionable error when the configured SQL schema is outdated.

The existing `create_tables` option remains useful for empty development
databases, but it is not treated as a migration mechanism because SQLAlchemy's
`create_all` does not alter existing tables, constraints, or indexes.

Asynchronous mode preserves standard TAXII status responses and does not add
padding, streamed whitespace, or custom response fields. Internal operation and
collection metadata remain available for diagnostics without changing the
protocol payload.

Before enabling asynchronous mode in production, tests must cover:

- Concurrent FIFO admission to the same collection
- Parallel claims for different collections
- Worker death before, during, and after a batch commit
- Lease expiry and stale-worker fencing
- PostgreSQL `SKIP LOCKED` and notification wakeups
- Portable transactional claims on supported non-PostgreSQL databases
- Per-collection and global admission races
- Upsert and delete ordering
- Retry checkpoint idempotency
- Successful payload cleanup and counter release
- Terminal failure retention and subsequent FIFO progress
