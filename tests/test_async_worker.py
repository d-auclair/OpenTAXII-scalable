from types import SimpleNamespace
from unittest.mock import Mock, patch

from opentaxii.async_worker import _load_api


def _worker_api(only_keep_latest_version=False):
    return SimpleNamespace(
        only_keep_latest_version=only_keep_latest_version,
        configure_async_queue=Mock(),
        process_next_async_task=Mock(),
    )


def test_async_worker_applies_top_level_latest_only_setting():
    api = _worker_api()
    config = {
        "taxii2": {
            "only_keep_latest_version": True,
            "async_queue": {"enabled": True},
            "persistence_api": {"class": "test.Persistence", "parameters": {}},
        }
    }

    with (
        patch("opentaxii.async_worker.ServerConfig", return_value=config),
        patch("opentaxii.async_worker.initialize_api", return_value=api),
    ):
        _load_api()

    assert api.only_keep_latest_version is True


def test_async_worker_preserves_explicit_persistence_setting():
    api = _worker_api(only_keep_latest_version=False)
    config = {
        "taxii2": {
            "only_keep_latest_version": True,
            "async_queue": {"enabled": True},
            "persistence_api": {
                "class": "test.Persistence",
                "parameters": {"only_keep_latest_version": False},
            },
        }
    }

    with (
        patch("opentaxii.async_worker.ServerConfig", return_value=config),
        patch("opentaxii.async_worker.initialize_api", return_value=api),
    ):
        _load_api()

    assert api.only_keep_latest_version is False
