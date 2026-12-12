=================
Running OpenTAXII
=================

To run OpenTAXII in production it is recommended to use `standalone WSGI
container
<http://flask.pocoo.org/docs/1.0/tutorial/deploy/#run-with-a-production-server>`_
that works with Flask. In this example we use `Gunicorn WSGI HTTP Server
<http://gunicorn.org/>`_. For complete logging configuration we recommend
Gunicorn 19.8 and above.

.. note::
	Run ``pip install gunicorn`` to install gunicorn. Yes, it's that simple.

To run OpenTAXII with Gunicorn execute::

    (venv) $ gunicorn opentaxii.http:app \
      --bind localhost:9000 --config python:opentaxii.http

Common practice is to wrap gunicorn execution into `supervisord <http://supervisord.org>`_, to be able to monitor, start, and stop it easily.

Example supervisord configuration file:

.. code-block:: ini

    [program:opentaxii]

    command =
        /opt/eclecticiq/opentaxii-venv/bin/gunicorn opentaxii.http:app
            --workers 2
            --log-level info
            --log-file -
            --timeout 600
            --bind localhost:9000
            --config python:opentaxii.http
    environment =
        OPENTAXII_CONFIG="/opt/eclecticiq/custom-opentaxii-configuration.yml"

    stdout_logfile = /var/log/opentaxii.log
    redirect_stderr = true
    autostart = true
    autorestart = true


Database upgrades
=================

``create_tables`` creates tables which do not exist, but it does not alter an
existing table when the OpenTAXII schema changes. Upgrade configured SQL
databases before starting a newer OpenTAXII release::

    (venv) $ opentaxii-db-upgrade

The command reads ``OPENTAXII_CONFIG`` in the same way as the server. An
additional configuration file can be supplied explicitly::

    (venv) $ opentaxii-db-upgrade --config /path/to/opentaxii.yml

Use ``--check`` in deployment health checks or release automation. It performs
no writes and exits non-zero if any configured SQL component is outdated::

    (venv) $ opentaxii-db-upgrade --check

Migrations are versioned separately for authentication, TAXII 1 persistence,
and TAXII 2 persistence, even when those components share one physical
database. Application processes validate registered schema versions at startup
and report the upgrade command when a migration is required. Run upgrades once
as a deployment or init step rather than concurrently in every Gunicorn or
queue-worker process.
The TAXII 2 upgrade also establishes missing baseline tables on an empty or
partially initialized database before applying tables with foreign-key
dependencies.


Asynchronous TAXII 2 writes
===========================

Synchronous writes remain the default. To durably accept writes before doing
database processing, enable the queue in the TAXII 2 configuration::

    taxii2:
      async_queue:
        enabled: true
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

Run the migration before enabling the web or worker services, then start one
dedicated worker pool::

    (venv) $ opentaxii-db-upgrade
    (venv) $ opentaxii-async-queue

``opentaxii-async-queue --workers 4`` overrides the configured process count.
``--max-tasks-per-worker`` overrides how often children are cleanly recycled
to return allocator high-water memory to the operating system.
The pool drains work immediately and waits only when no eligible task remains.
PostgreSQL uses ``SKIP LOCKED`` and ``LISTEN/NOTIFY``; other SQLAlchemy
backends use the portable locking and polling path. Do not start a worker pool
inside each Gunicorn process.

TAXII collection object responses use HTTP chunked transfer with standard JSON
syntax. PostgreSQL reads use a read-only repeatable snapshot and a server-side
cursor. For byte-bounded pages, the JSON envelope is opened before the first
cursor fetch, and ``more`` and ``next`` are appended after the page boundary is
known. Other databases retain the portable materialized path. No
envelope-sized JSON string is built in memory.
OpenTAXII enforces a transaction-local 900-second minimum for PostgreSQL's
effective ``idle_in_transaction_session_timeout`` on streaming and
byte-bounded object-read sessions. Higher configured values are preserved.
The preliminary request-scoped transaction used for collection and permission
lookup is closed before the dedicated object-read transaction begins.
PostgreSQL returns stored JSON text alongside the indexed identity fields. The
application joins those fragments without parsing and rebuilding the object
graph or making a memory-intensive JSON-to-JSONB round trip.
The HTTP layer coalesces output into chunks of up to 256 KiB and also flushes
available object data approximately once per second. This prevents a slow page
of small objects from remaining silent merely because it has not filled one
size-based chunk. Unbounded PostgreSQL reads probe the indexed ordering
endpoints for the TAXII date headers instead of aggregating the complete
result. Lazy byte-bounded responses omit those optional headers because their
exact bounds are not known until after the HTTP headers have been sent. Up to
16384 rows are fetched at a time by default.
Configure ``stream_idle_transaction_timeout_seconds`` and
``stream_objects_batch_size`` on the TAXII 2 SQL persistence API to tune these
values; set the timeout to ``0`` to opt out. Byte-bounded pages begin with an
exact one-row keyset query, flush that object, and double successful batches up
to 10 rows by default, configurable with ``page_objects_batch_size``. Internal
queries do not add the ordinary pagination look-ahead row. Requests carrying
an object ``limit`` are paginated at approximately 25 MiB of encoded STIX data
by default; the byte budget may stop a page before the client's object-count
limit. Requests without ``limit`` retain the unbounded PostgreSQL stream.
Configure ``max_page_bytes`` to change the paged-request budget, or set it to
``0`` to disable the byte cap.
PostgreSQL incremental sort is disabled within object-read transactions by
default so the ordered collection pagination index remains eligible for large
versioned collections. This is configurable with
``postgresql_disable_incremental_sort`` and does not change the database-wide
setting.

The supplied Gunicorn configuration logs ``gunicorn.worker_abort`` when the
master terminates a worker, including the effective timeout. An interrupted
object response also logs ``taxii2.objects.stream_terminated`` when the worker
has enough time to report the process-level exception. Check the actual
Gunicorn command line in production: an explicit ``--timeout`` overrides the
600-second value in the supplied container command.

Asynchronous upserts are admitted as opaque, non-empty request bodies. JSON
decoding and STIX object validation run in the queue worker; the initial
pending status therefore reports zero counts until processing begins. Workers
clean up to three expired records after each task and before an idle wait, with
a bounded timed pass as a fallback.

Retryable processing errors use exponential backoff. After ``max_attempts``
processing attempts (three by default), the task is archived as a terminal
failure and its TAXII status completes with the remaining objects reported as
failures. Expired worker leases consume the same attempt budget. Failure
archive rows, including any retained payload, are deleted after
``failure_retention_hours`` (seven days by default).

When a collection reaches ``depth``, only writes to that collection receive
HTTP 429. ``max_queued_bytes`` is a deployment-wide logical safeguard. Both
responses include the configured ``Retry-After`` value. Upserts and explicit
deletes share one FIFO per collection, and successful queue payloads are
removed as soon as their status is finalized.


Using SSL/TLS
=============

If you want to run OpenTAXII with SSL, you need to use a web server like `Nginx <https://nginx.org/en/>`_, that provides SSL/TLS layer. You can find details on how to run Nginx with SSL `here <https://nginx.org/en/docs/http/configuring_https_servers.html>`_.

Make sure you configure your TAXII services in OpenTAXII with proper protocol bindings:

    * use ``urn:taxii.mitre.org:protocol:https:1.0`` if you're planning on serving data via HTTPS.
    * use ``urn:taxii.mitre.org:protocol:http:1.0`` if the server is going to support unsecure HTTP as well.

You can use multiple protocol bindings per service. That would tell OpenTAXII you want to advertise services over both HTTPs and HTTP. TAXII services create external URLs according to their protocol bindings, using ``http://`` or ``https://`` schemas.

Continue to :doc:`Manage OpenTAXII <../usage/index>` pages to learn how to manage the OpenTAXII instance.

.. vim: set spell spelllang=en:
