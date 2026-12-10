# Differences from the original OpenTAXII

This document summarizes behavior added or changed relative to the January 5,
2026 OpenTAXII baseline (`1506bb7f54c2da3e839ccdfd5c5bcd16c928a9ac`). It is
intended as a migration reference rather than a complete code-level changelog.

## Summary

| Area | Original behavior | Scalable branch behavior |
| --- | --- | --- |
| Object responses | Primarily count-limited and materialized | Count remains an upper bound; PostgreSQL responses are also limited by encoded size and streamed |
| Pagination | TAXII `more` and `next` | Same TAXII fields, with stable `(date_added, id)` keyset cursors |
| PostgreSQL page reads | One query for the requested page | Small internal keyset queries in one repeatable-read snapshot |
| Writes | Request-sized database operations | Configurable upsert and delete batches |
| Long-running ingestion | Synchronous request processing | Synchronous by default; optional durable asynchronous queue |
| Schema changes | Table creation without versioned upgrades | Versioned migrations and schema-version checks |
| Connection handling | Shared request-oriented SQLAlchemy behavior | Request isolation, explicit stream cleanup, and post-fork connection checks |
| Logging | General request and error logging | Structured stream, batch, queue, retry, and cleanup events |

## Object reads and pagination

Object responses have an encoded-data target of 25 MiB by default. The client
`limit` is still enforced, but it is an upper bound rather than a guarantee
that every page contains that many objects. If adding another object would
exceed the byte target, the response ends with the standard TAXII `more` and
`next` fields. A single object larger than the target is returned by itself so
the cursor can advance.

PostgreSQL object reads use `(date_added, id)` keyset pagination and the
collection pagination index. The default latest-version filter probes the
existing `(collection_id, id, version)` unique index rather than aggregating
all versions for every candidate row.

PostgreSQL object-read transactions disable incremental sort by default. The
setting is transaction-local and configurable. Cursor predicates and ordering
use the complete `(collection_id, date_added, id)` key so the planner can use
the collection pagination index instead of scanning and sorting a date-only
index.

Byte-bounded pages start with an exact one-row internal keyset query, flush
that object, and then double batch sizes up to 10 rows by default. The internal
queries do not add the ordinary pagination look-ahead row. These queries share
one read-only, repeatable-read transaction. A client request for 500 objects is
still one TAXII request and response, but PostgreSQL processes it as a sequence
of small queries so completed rows can reach the response between database
operations.

The byte limit applies only when the request includes an object ``limit``.
Requests without ``limit`` use the unbounded PostgreSQL cursor stream.

The TAXII JSON envelope is streamed instead of being constructed as one large
string. Output is coalesced up to 256 KiB and available data is flushed
approximately once per second. Nginx buffering is disabled through the
response headers. PostgreSQL returns stored JSON text, which is joined with the
indexed identity fields without parsing and rebuilding the complete object.

Lazy byte-bounded responses do not include the optional TAXII first/last date
headers because the final page boundary is not known when HTTP headers are
sent. Unbounded PostgreSQL streams still calculate those headers with indexed
endpoint probes.

Non-PostgreSQL persistence backends retain the materialized read path. Custom
backends can continue using the existing persistence interface; streaming is
an optional backend capability.

## Database transaction and connection handling

Long PostgreSQL object reads use a dedicated transaction instead of leaving the
request-scoped collection and permission transaction open. The stream owns its
cursor, session, and connection and closes them when the response completes,
fails, or is abandoned.

The effective PostgreSQL `idle_in_transaction_session_timeout` is raised to a
configurable minimum of 900 seconds for object-read transactions. A higher
database or role value is preserved, and setting the application value to `0`
disables this adjustment.

SQLAlchemy sessions are isolated per request. Connections inherited across a
Gunicorn fork are rejected instead of being reused by the child process.
Additional log events distinguish response aborts, database failures, cleanup
failures, and Gunicorn worker termination.

## Object writes and deletes

Object upserts and deletes are divided into configurable database batches. The
defaults are 1,000 objects per upsert batch and 400 objects per delete batch.
Each batch completes independently, limiting transaction size and the number
of SQL parameters in one statement.

Concurrent mutations of the same STIX object use database locking and retry
handling. Mutations for unrelated objects or collections can proceed
independently. An optional `only_keep_latest_version` setting removes older
versions when a newer version is stored. The setting is applied to synchronous
writes and to the separate asynchronous queue worker processes.

Bulk deletion of multiple object IDs is supported.

## Optional asynchronous ingestion

Asynchronous ingestion is disabled by default. When enabled, object uploads
and deletes are stored in a database-backed queue and processed by a separate
`opentaxii-async-queue` worker service. The HTTP request returns a standard
TAXII pending status resource, which is queried through the existing status
endpoint.

The queue records collection order, payload size, checkpoints, attempts,
leases, and completion state. It supports parallel work across collections,
while preserving write order within a collection. Configurable global and
per-collection capacity limits return HTTP 429 with `Retry-After` when no more
work can be admitted. Failed payload retention and completed-task cleanup are
also bounded by configuration.

Enabling the queue adds a separately scaled service and additional database
connections. Deployments that leave it disabled continue using synchronous
writes.

## Validation, limits, and logging

The branch also changes the following request and logging behavior:

- request-size limits are enforced while reading the body, including chunked
  requests without `Content-Length`;
- invalid pagination limits and malformed TAXII envelopes are rejected before
  persistence work begins;
- bearer tokens, passwords, signing secrets, and complete invalid STIX objects
  are excluded from logs;
- a missing or insecure default authentication secret produces an error-level
  log event at startup;
- stream setup, first database batch, page size, response chunks, retries,
  queue activity, and cleanup outcomes are logged as structured events;
- JWT `token_ttl_secs` is interpreted as seconds. The original SQL
  implementation treated it as minutes, so the default changes from 60 hours
  to one hour.

## Schema and deployment changes

Database changes are managed through versioned migrations. Existing databases
must be checked and upgraded before the application is started:

```text
opentaxii-db-upgrade --check
opentaxii-db-upgrade
```

The migrations add the durable queue tables and the compound index used for
collection pagination. Startup can verify that the pagination and
latest-version indexes are present, and can be configured to fail if they are
missing.

Asynchronous ingestion requires the separate worker command. It should not be
started inside each Gunicorn process. Database pool capacity must account for
both web and queue-worker processes.

The supplied container uses the floating `python:3` image and a 600-second
Gunicorn timeout. An explicit Gunicorn `--timeout` in deployment configuration
overrides that value. Deployments requiring a fixed Python release should pin
the base image in their own build.

## Compatibility

The following interfaces remain in place:

- TAXII 2.1 object, manifest, version, and status resources;
- standard TAXII `more` and `next` pagination;
- synchronous writes as the default mode;
- PostgreSQL, MySQL/MariaDB, and SQLite through the SQL persistence layer;
- TAXII 1 endpoints;
- custom persistence backends using the materialized response path.

Clients must follow `more` and `next`; pages may contain fewer objects than the
requested count when the byte target is reached. PostgreSQL receives the
streaming and keyset-query implementation, while other SQL backends retain the
portable materialized implementation.

## Configurable defaults

| Setting | Default |
| --- | ---: |
| Encoded object target per page | 25 MiB |
| PostgreSQL internal page query | 1 row, increasing to 10 |
| Unbounded PostgreSQL cursor fetch | 16,384 rows |
| Object upsert batch | 1,000 objects |
| Object delete batch | 400 objects |
| Object-read idle timeout minimum | 900 seconds |
| PostgreSQL incremental sort for object reads | Disabled |
| Maximum request body | 200 MiB |
| Asynchronous queue | Disabled |

These values can be changed in the TAXII persistence or server configuration.
