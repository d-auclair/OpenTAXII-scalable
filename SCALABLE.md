# Why switch to OpenTAXII Scalable?

OpenTAXII Scalable is aimed at teams whose TAXII deployment has outgrown the
original request-at-a-time model. It keeps the familiar OpenTAXII and TAXII 2.1
interfaces, while making large collections, heavy feeds, and concurrent
clients much easier to operate reliably.

## The highlights

### Large collections no longer need giant responses

Object feeds are automatically divided into manageable pages based on encoded
size as well as object count. The default response target is approximately
25 MiB, with normal TAXII `more` and `next` values used to continue.

This is especially useful when a collection contains a mix of tiny indicators
and very large observed-data or relationship objects. Clients can request a
large count without forcing the server to build or transmit an unexpectedly
huge response.

One unusually large object is still returned on its own, so pagination always
makes progress.

### Faster, lower-memory downloads

PostgreSQL results and TAXII JSON responses are processed incrementally instead
of loading an entire result and response into memory first. The response begins
before the database has assembled the page, avoiding a long silent wait before
the first byte reaches a proxy or client.

In practice, this means:

- lower memory pressure in web workers;
- earlier delivery of response data;
- fewer failures caused by large collections or objects;
- less work repeated when a client needs to resume;
- better behavior behind Nginx and other streaming-friendly proxies.

The database queries are also designed around stable indexed pagination, so
continuing through a feed does not require repeatedly scanning or counting the
whole result set.

### Large writes do not monopolize the database

Object uploads and deletes are processed in configurable batches. Each batch
uses efficient database-native operations and completes independently, keeping
transactions and lock durations bounded.

Concurrent updates to the same STIX objects are serialized safely, while work
for unrelated objects and collections can continue in parallel. Retryable
database conflicts are handled automatically.

An optional setting can retain only the newest version of each STIX object for
deployments that do not need historical versions.

### Optional asynchronous ingestion

For feeds where uploads can take longer than an HTTP proxy will tolerate,
OpenTAXII Scalable can durably accept the request and process it in a separate
worker pool.

The client receives a standard TAXII pending status resource and can poll the
existing status endpoint. No proprietary heartbeat data or invalid JSON is
added to keep the connection alive.

The queue provides:

- strict write ordering within each collection;
- parallel processing across different collections;
- bounded queue depth and storage consumption;
- HTTP 429 backpressure when capacity is full;
- leases and fencing so a stalled worker cannot overwrite a replacement;
- checkpoints and safe retries after worker or database failures;
- automatic cleanup and bounded failed-payload retention.

Asynchronous ingestion is opt-in. Synchronous writes remain the default.

### Better behavior under concurrency

Database sessions are isolated per request and cleaned up deterministically.
Connections inherited across Gunicorn worker forks are rejected rather than
being reused unsafely.

The result is a server that is less likely to exhaust its connection pool or
leave idle transactions behind during long reads, aborted downloads, failed
authentication, or database retries.

### Safer production defaults

The scalable fork adds several protections that are useful even in modest
deployments:

- request-size limits are enforced while the body is being read, including
  chunked uploads without a `Content-Length` header;
- secrets, bearer tokens, passwords, and complete invalid STIX objects are not
  copied into logs;
- insecure default signing secrets produce a prominent error;
- JWT lifetime configuration is correctly interpreted in seconds;
- invalid pagination limits and malformed envelopes are rejected early;
- structured logs expose page sizes, stream duration, queue activity, retries,
  failures, and cleanup activity.

## What stays familiar

- TAXII 2.1 clients continue to use standard object, manifest, version, and
  status resources.
- Existing synchronous writes remain available and are still the default.
- Normal TAXII `more` and `next` pagination is used.
- PostgreSQL, MySQL/MariaDB, and SQLite remain supported by the SQL persistence
  layer, although PostgreSQL receives the strongest streaming and concurrency
  optimizations.
- TAXII 1 remains available and benefits from the shared connection and request
  hardening.
- Custom persistence backends can keep the original materialized read path;
  streaming and asynchronous queue support are optional backend capabilities.

## Additional capabilities

- Bulk deletion of multiple object IDs in one request.
- Configurable object upsert and delete batch sizes.
- Configurable response-size and database-fetch limits.
- Runtime verification of the indexes needed for efficient pagination.
- Standalone API-root and collection management utilities with dry-run support.
- A dedicated worker command that can be scaled independently from Gunicorn.
- Versioned, checkable database migrations suitable for deployment automation.

## Who benefits most?

OpenTAXII Scalable is a strong fit when one or more of these are true:

- collections contain hundreds of thousands or millions of rows;
- individual STIX objects can be very large;
- TAXII clients request large page sizes;
- uploads or downloads cross proxy timeout boundaries;
- several clients read or write concurrently;
- web-worker memory or database connections are becoming operational limits;
- accepted writes must survive web-worker restarts;
- ingestion needs explicit backpressure rather than uncontrolled queue growth.

For a small, low-volume installation, the original behavior may be sufficient.
The scalable fork is most valuable when predictable resource usage and failure
recovery matter more than keeping the deployment minimal.

## What to plan for when switching

### Run the database upgrade

The scalable fork uses versioned database migrations. Existing installations
must run:

```text
opentaxii-db-upgrade --check
opentaxii-db-upgrade
```

The upgrade adds queue tables and the compound index used for collection
pagination. Application startup detects an outdated schema rather than running
against it silently.

### Make sure clients follow pagination

A page can end before the requested object count when it reaches the response
size target. Clients must follow `more` and `next`, as required by TAXII, rather
than assuming every page contains exactly the requested count.

### Deploy workers only if asynchronous mode is enabled

Async ingestion requires a separate `opentaxii-async-queue` service. It should
be scaled and monitored independently from the Gunicorn web service. Database
pool sizing must include both web and queue-worker processes.

### Review authentication lifetime

The original SQL authentication implementation accidentally treated
`token_ttl_secs` as minutes. The scalable fork correctly treats it as seconds,
making the default token lifetime one hour rather than 60 hours.

### Review the container change

The supplied image now follows the floating `python:3` base and uses a
600-second Gunicorn timeout. Organizations that require a fixed Python version
should pin the base image in their own build.

## Sensible defaults, adjustable limits

The default configuration is designed to work without enabling the optional
queue:

| Setting | Default | Purpose |
| --- | ---: | --- |
| Response target | 25 MiB | Keeps downloads and proxy behavior predictable |
| Page database fetch | 10 rows | Limits spikes from unusually large objects |
| Unbounded stream fetch | 16,384 rows | Reduces database round trips during streaming |
| Upload batch | 1,000 objects | Bounds write transactions |
| Delete batch | 400 objects | Bounds delete transactions and SQL parameters |
| Object-read idle timeout minimum | 900 seconds | Protects active cursor reads from short DB defaults |
| Maximum request body | 200 MiB | Rejects oversized uploads while reading |
| Async queue | Disabled | Preserves synchronous behavior until explicitly enabled |

All of these limits are configurable.

## Bottom line

The original OpenTAXII codebase works well for straightforward deployments.
OpenTAXII Scalable builds on it for production feeds where response size,
worker memory, database contention, proxy timeouts, and recovery from partial
failures are everyday concerns.

The main reason to switch is predictability: large reads are paged and
streamed, large writes are bounded, optional ingestion is durable, and database
resources have explicit lifecycle and capacity controls.

This comparison is based on the January 5, 2026 OpenTAXII baseline
`1506bb7f54c2da3e839ccdfd5c5bcd16c928a9ac` and the December 8, 2026 scalable
revision `37fdbb4f3c1a5e207d9641afb9e95ccb75b2273a`.
