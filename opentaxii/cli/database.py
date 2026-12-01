"""Database schema management commands."""

import argparse
import inspect
from collections import defaultdict
from typing import Dict, Iterable, List, Optional, Tuple, Type

import sqlalchemy

from opentaxii.common.sqldb import BaseSQLDatabaseAPI
from opentaxii.config import ServerConfig
from opentaxii.schema import (
    get_current_version,
    get_latest_version,
    upgrade_schema,
)
from opentaxii.utils import import_class


ConfiguredAPI = Tuple[str, Type[BaseSQLDatabaseAPI], Dict]


def _configured_apis(config: ServerConfig) -> Iterable[ConfiguredAPI]:
    candidates = [("auth", config.get("auth_api"))]
    for component in ("taxii1", "taxii2"):
        component_config = config.get(component)
        candidates.append(
            (
                component,
                component_config.get("persistence_api")
                if component_config
                else None,
            )
        )

    for default_component, api_config in candidates:
        if not api_config:
            continue
        api_class = import_class(api_config["class"])
        if not issubclass(api_class, BaseSQLDatabaseAPI):
            continue
        component = api_class.SCHEMA_COMPONENT or default_component
        yield component, api_class, dict(api_config.get("parameters") or {})


def _engine_config(api_class: Type[BaseSQLDatabaseAPI], parameters: Dict):
    parameters = dict(parameters)
    try:
        db_connection = parameters.pop("db_connection")
    except KeyError as error:
        raise ValueError(
            f"{api_class.__module__}.{api_class.__name__} has no db_connection"
        ) from error

    api_parameters = {
        name
        for name, parameter in inspect.signature(api_class.__init__).parameters.items()
        if name != "self"
        and parameter.kind
        not in (inspect.Parameter.VAR_KEYWORD, inspect.Parameter.VAR_POSITIONAL)
    }
    for name in api_parameters:
        parameters.pop(name, None)
    return db_connection, parameters


def _migration_targets(config: ServerConfig, components: Optional[List[str]] = None):
    grouped = defaultdict(lambda: {"components": set(), "engine_parameters": {}})
    selected = set(components or ())
    for component, api_class, parameters in _configured_apis(config):
        if selected and component not in selected:
            continue
        db_connection, engine_parameters = _engine_config(api_class, parameters)
        target = grouped[db_connection]
        target["components"].add(component)
        if not target["engine_parameters"]:
            target["engine_parameters"] = engine_parameters
    return grouped


def database_upgrade(argv=None) -> int:
    """Upgrade all configured SQL databases to the latest registered schema."""

    parser = argparse.ArgumentParser(
        description="Upgrade configured OpenTAXII database schemas",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--config",
        help="additional OpenTAXII YAML configuration file",
    )
    parser.add_argument(
        "--component",
        action="append",
        choices=("auth", "taxii1", "taxii2"),
        help="upgrade only this component; may be specified more than once",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="check versions without modifying the database",
    )
    args = parser.parse_args(argv)

    config = ServerConfig(extra_configs=[args.config] if args.config else None)
    targets = _migration_targets(config, args.component)
    if not targets:
        parser.error("no configured SQL database backends matched the selection")

    outdated = False
    for db_connection, target in targets.items():
        engine = sqlalchemy.create_engine(
            db_connection, **target["engine_parameters"]
        )
        display_url = engine.url.render_as_string(hide_password=True)
        try:
            for component in sorted(target["components"]):
                latest = get_latest_version(component)
                if args.check:
                    with engine.connect() as connection:
                        current = get_current_version(connection, component)
                    state = "current" if current == latest else "outdated"
                    outdated = outdated or current != latest
                else:
                    current = upgrade_schema(engine, component)
                    state = "upgraded" if current else "initialized"
                print(
                    f"{display_url} {component}: version {current}/{latest} ({state})"
                )
        finally:
            engine.dispose()
    return 1 if outdated else 0

