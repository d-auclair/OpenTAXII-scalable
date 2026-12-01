"""Versioned database schema migrations for SQL persistence backends."""

import datetime
import importlib
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional

import sqlalchemy
from sqlalchemy.engine import Connection, Engine


SCHEMA_VERSION_TABLE = "opentaxii_schema_version"

_metadata = sqlalchemy.MetaData()
schema_version = sqlalchemy.Table(
    SCHEMA_VERSION_TABLE,
    _metadata,
    sqlalchemy.Column("component", sqlalchemy.String(50), primary_key=True),
    sqlalchemy.Column("version", sqlalchemy.Integer, nullable=False),
    sqlalchemy.Column("updated_at", sqlalchemy.DateTime(timezone=True), nullable=False),
)


class SchemaMigrationError(RuntimeError):
    """Raised when a database schema cannot be migrated safely."""


class SchemaOutOfDateError(SchemaMigrationError):
    """Raised when application startup finds an outdated schema."""


@dataclass(frozen=True)
class Migration:
    """A single ordered migration for one OpenTAXII database component."""

    component: str
    version: int
    name: str
    upgrade: Callable[[Connection], None]


_migrations: Dict[str, List[Migration]] = {}
_migrations_loaded = False


def _load_migrations() -> None:
    global _migrations_loaded
    if not _migrations_loaded:
        importlib.import_module("opentaxii.schema_migrations")
        _migrations_loaded = True


def register_migration(
    component: str, version: int, name: str
) -> Callable[[Callable[[Connection], None]], Callable[[Connection], None]]:
    """Register a migration and validate that component versions are contiguous."""

    def _decorator(callback: Callable[[Connection], None]):
        migrations = _migrations.setdefault(component, [])
        if any(migration.version == version for migration in migrations):
            raise SchemaMigrationError(
                f"Duplicate migration version {version} for {component}"
            )
        migrations.append(Migration(component, version, name, callback))
        migrations.sort(key=lambda migration: migration.version)
        expected = list(range(1, len(migrations) + 1))
        actual = [migration.version for migration in migrations]
        if actual != expected:
            migrations.remove(
                next(item for item in migrations if item.version == version)
            )
            raise SchemaMigrationError(
                f"Migration versions for {component} must be contiguous: {actual}"
            )
        return callback

    return _decorator


def get_migrations(component: str) -> List[Migration]:
    """Return registered migrations in execution order."""

    _load_migrations()
    return list(_migrations.get(component, ()))


def get_latest_version(component: str) -> int:
    """Return the latest registered version for a component."""

    migrations = get_migrations(component)
    return migrations[-1].version if migrations else 0


def _utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def _has_version_table(connection: Connection) -> bool:
    return sqlalchemy.inspect(connection).has_table(SCHEMA_VERSION_TABLE)


def get_current_version(connection: Connection, component: str) -> int:
    """Read a component version; legacy untracked databases are version zero."""

    if not _has_version_table(connection):
        return 0
    value = connection.execute(
        sqlalchemy.select(schema_version.c.version).where(
            schema_version.c.component == component
        )
    ).scalar()
    return int(value or 0)


def _ensure_component_row(connection: Connection, component: str) -> None:
    schema_version.create(bind=connection, checkfirst=True)
    existing = connection.execute(
        sqlalchemy.select(schema_version.c.component).where(
            schema_version.c.component == component
        )
    ).scalar()
    if existing is None:
        connection.execute(
            schema_version.insert().values(
                component=component,
                version=0,
                updated_at=_utcnow(),
            )
        )


def upgrade_schema(
    engine: Engine, component: str, target_version: Optional[int] = None
) -> int:
    """Upgrade one component and return its resulting schema version.

    Each migration has its own transaction. The component version row is locked
    while a migration runs, preventing two upgrade commands from applying the
    same migration concurrently on databases which support row locks.
    """

    migrations = get_migrations(component)
    latest_version = get_latest_version(component)
    if target_version is None:
        target_version = latest_version
    if target_version < 0 or target_version > latest_version:
        raise SchemaMigrationError(
            f"Invalid target version {target_version} for {component}; "
            f"latest is {latest_version}"
        )

    with engine.begin() as connection:
        _ensure_component_row(connection, component)

    while True:
        with engine.begin() as connection:
            current_version = connection.execute(
                sqlalchemy.select(schema_version.c.version)
                .where(schema_version.c.component == component)
                .with_for_update()
            ).scalar_one()
            if current_version > latest_version:
                raise SchemaMigrationError(
                    f"Database schema for {component} is version "
                    f"{current_version}, newer than supported version "
                    f"{latest_version}"
                )
            if current_version >= target_version:
                return int(current_version)

            migration = migrations[current_version]
            if migration.version != current_version + 1:
                raise SchemaMigrationError(
                    f"Missing migration {current_version + 1} for {component}"
                )
            migration.upgrade(connection)
            connection.execute(
                schema_version.update()
                .where(schema_version.c.component == component)
                .values(version=migration.version, updated_at=_utcnow())
            )


def validate_schema(engine: Engine, component: str) -> None:
    """Raise when a component is older than its registered schema version."""

    latest_version = get_latest_version(component)
    with engine.connect() as connection:
        current_version = get_current_version(connection, component)
    if current_version != latest_version:
        raise SchemaOutOfDateError(
            f"Database schema for {component} is version {current_version}; "
            f"version {latest_version} is required. Run opentaxii-db-upgrade."
        )
