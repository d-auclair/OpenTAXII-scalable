"""Dedicated process pool for durable TAXII 2 mutation jobs."""

import argparse
import multiprocessing
import os
import signal
import time
import uuid

import structlog

from opentaxii.config import ServerConfig
from opentaxii.utils import configure_logging, initialize_api


log = structlog.get_logger(__name__)


def _load_api(config_path=None):
    config = ServerConfig(extra_configs=[config_path] if config_path else None)
    taxii2 = config.get("taxii2") or {}
    settings = taxii2.get("async_queue") or {}
    if not settings.get("enabled", False):
        raise RuntimeError("taxii2.async_queue.enabled must be true")
    api = initialize_api(taxii2["persistence_api"])
    required = ("configure_async_queue", "process_next_async_task")
    if not all(hasattr(api, name) for name in required):
        raise RuntimeError(
            "the configured TAXII 2 persistence backend does not support async_queue"
        )
    api.configure_async_queue(settings)
    return config, api


def _worker_main(config_path, stop_event, worker_number):
    config, api = _load_api(config_path)
    configure_logging(config["logging"], plain=True)
    owner = f"{os.uname().nodename}:{os.getpid()}:{worker_number}:{uuid.uuid4()}"
    next_cleanup = 0.0
    log.info("taxii2.async_queue.worker_started", owner=owner)
    while not stop_event.is_set():
        try:
            processed = api.process_next_async_task(owner)
        except Exception:
            log.exception("taxii2.async_queue.worker_iteration_failed", owner=owner)
            api.wait_for_async_task(api.async_queue["poll_interval_seconds"])
            continue
        now = time.monotonic()
        if now >= next_cleanup:
            try:
                api.async_queue_cleanup()
            except Exception:
                log.exception("taxii2.async_queue.cleanup_failed", owner=owner)
            next_cleanup = now + 3600
        if processed:
            # Drain immediately before entering an idle wait.
            continue
        api.wait_for_async_task(api.async_queue["poll_interval_seconds"])
    log.info("taxii2.async_queue.worker_stopped", owner=owner)


def async_queue_worker(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the durable TAXII 2 asynchronous mutation worker pool",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--config", help="additional OpenTAXII YAML configuration")
    parser.add_argument("--workers", type=int, help="override configured worker count")
    args = parser.parse_args(argv)

    config, api = _load_api(args.config)
    configure_logging(config["logging"], plain=True)
    workers = args.workers or api.async_queue["workers"]
    if workers < 1:
        parser.error("--workers must be at least 1")
    if api.db.engine.dialect.name == "sqlite" and workers > 1:
        log.warning(
            "taxii2.async_queue.sqlite_single_writer",
            configured_workers=workers,
        )
        workers = 1
    api.db.engine.dispose()

    context = multiprocessing.get_context("spawn")
    stop_event = context.Event()

    def _stop(signum, frame):
        stop_event.set()

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    processes = [
        context.Process(
            target=_worker_main,
            args=(args.config, stop_event, number),
            name=f"opentaxii-async-queue-{number}",
        )
        for number in range(1, workers + 1)
    ]
    for process in processes:
        process.start()
    try:
        while not stop_event.is_set():
            for process in processes:
                process.join(timeout=0.5)
                if process.exitcode not in (None, 0):
                    stop_event.set()
                    raise RuntimeError(
                        f"async queue worker {process.name} exited {process.exitcode}"
                    )
    finally:
        stop_event.set()
        for process in processes:
            process.join(timeout=30)
            if process.is_alive():
                process.terminate()
                process.join(timeout=5)
    return 0
