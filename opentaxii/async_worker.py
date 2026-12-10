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


def _cleanup_slice(api, owner=None, reconcile=False):
    try:
        result = api.async_queue_cleanup(limit=3, reconcile=reconcile)
        if any(result.values()):
            log.info(
                "taxii2.async_queue.cleanup_completed",
                owner=owner,
                **result,
            )
    except Exception:
        log.exception("taxii2.async_queue.cleanup_failed", owner=owner)


def _load_api(config_path=None):
    config = ServerConfig(extra_configs=[config_path] if config_path else None)
    taxii2 = config.get("taxii2") or {}
    settings = taxii2.get("async_queue") or {}
    if not settings.get("enabled", False):
        raise RuntimeError("taxii2.async_queue.enabled must be true")
    api_config = taxii2["persistence_api"]
    api = initialize_api(api_config)
    api_parameters = api_config.get("parameters") or {}
    if (
        "only_keep_latest_version" not in api_parameters
        and hasattr(api, "only_keep_latest_version")
    ):
        # Keep worker configuration consistent with TAXII2Server. The worker
        # performs the database mutation, so applying this setting only in the
        # HTTP process would retain every historical version for queued writes.
        api.only_keep_latest_version = bool(
            taxii2.get("only_keep_latest_version", False)
        )
    required = ("configure_async_queue", "process_next_async_task")
    if not all(hasattr(api, name) for name in required):
        raise RuntimeError(
            "the configured TAXII 2 persistence backend does not support async_queue"
        )
    api.configure_async_queue(settings)
    api.async_allow_custom_properties = bool(
        taxii2.get("allow_custom_properties", True)
    )
    return config, api


def _worker_main(config_path, stop_event, worker_number, max_tasks):
    config, api = _load_api(config_path)
    configure_logging(config["logging"], plain=True)
    owner = f"{os.uname().nodename}:{os.getpid()}:{worker_number}:{uuid.uuid4()}"
    processed_tasks = 0
    log.info(
        "taxii2.async_queue.worker_started",
        owner=owner,
        only_keep_latest_version=getattr(
            api, "only_keep_latest_version", None
        ),
    )
    while not stop_event.is_set():
        try:
            processed = api.process_next_async_task(owner)
        except Exception:
            log.exception("taxii2.async_queue.worker_iteration_failed", owner=owner)
            _cleanup_slice(api, owner=owner)
            api.wait_for_async_task(api.async_queue["poll_interval_seconds"])
            continue
        # Keep cleanup work small and steady: one slice after every task and
        # once before each idle wait.
        _cleanup_slice(api, owner=owner)
        if processed:
            processed_tasks += 1
            if processed_tasks >= max_tasks:
                log.info(
                    "taxii2.async_queue.worker_recycling",
                    owner=owner,
                    processed_tasks=processed_tasks,
                )
                break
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
    parser.add_argument(
        "--max-tasks-per-worker",
        type=int,
        help="recycle each child after this many completed task attempts",
    )
    args = parser.parse_args(argv)

    config, api = _load_api(args.config)
    configure_logging(config["logging"], plain=True)
    workers = (
        args.workers if args.workers is not None else api.async_queue["workers"]
    )
    if workers < 1:
        parser.error("--workers must be at least 1")
    max_tasks = (
        args.max_tasks_per_worker
        if args.max_tasks_per_worker is not None
        else api.async_queue["max_tasks_per_worker"]
    )
    if max_tasks < 1:
        parser.error("--max-tasks-per-worker must be at least 1")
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

    def _start_worker(number):
        process = context.Process(
            target=_worker_main,
            args=(args.config, stop_event, number, max_tasks),
            name=f"opentaxii-async-queue-{number}",
        )
        process.start()
        return process

    processes = {
        number: _start_worker(number) for number in range(1, workers + 1)
    }
    next_cleanup = 0.0
    try:
        while not stop_event.is_set():
            now = time.monotonic()
            if now >= next_cleanup:
                _cleanup_slice(api, owner="supervisor", reconcile=True)
                next_cleanup = now + 3600
            for number, process in list(processes.items()):
                process.join(timeout=0)
                if process.exitcode is None:
                    continue
                if process.exitcode != 0:
                    stop_event.set()
                    raise RuntimeError(
                        f"async queue worker {process.name} exited {process.exitcode}"
                    )
                if not stop_event.is_set():
                    processes[number] = _start_worker(number)
            stop_event.wait(0.5)
    finally:
        stop_event.set()
        for process in processes.values():
            process.join(timeout=30)
            if process.is_alive():
                process.terminate()
                process.join(timeout=5)
    return 0
