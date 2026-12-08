"""Gunicorn configuration which is safe to import before worker forks."""

# Keep this module free of application imports. Gunicorn loads configuration in
# its master process, where initializing OpenTAXII would create database pools
# whose sockets are then inherited by every worker.
logconfig_dict = {
    "version": 1,
    "disable_existing_loggers": False,
    "root": {},
    "loggers": {"gunicorn.error": {"level": "INFO", "propagate": True}},
}


def worker_abort(worker):
    """Expose worker timeouts which can otherwise resemble truncated streams."""

    worker.log.critical(
        "gunicorn.worker_abort pid=%s timeout_seconds=%s",
        worker.pid,
        worker.cfg.timeout,
    )
