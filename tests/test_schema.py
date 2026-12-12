from unittest.mock import patch

import sqlalchemy

from opentaxii.cli.database import database_upgrade
from opentaxii.persistence.sqldb import taxii2models
from opentaxii.schema import (
    SCHEMA_VERSION_TABLE,
    SchemaOutOfDateError,
    get_current_version,
    register_migration,
    upgrade_schema,
    validate_schema,
)
from tests.utils import conditional_raises


MIGRATED_COMPONENT = "test-migrated"
OUTDATED_COMPONENT = "test-outdated"


@register_migration(MIGRATED_COMPONENT, 1, "create test table")
def _create_test_table(connection):
    metadata = sqlalchemy.MetaData()
    sqlalchemy.Table(
        "opentaxii_migration_test",
        metadata,
        sqlalchemy.Column("id", sqlalchemy.Integer, primary_key=True),
    ).create(bind=connection, checkfirst=True)


@register_migration(OUTDATED_COMPONENT, 1, "unapplied test migration")
def _unapplied_migration(connection):
    del connection


def test_upgrade_schema_is_versioned_and_idempotent():
    engine = sqlalchemy.create_engine("sqlite://")

    assert upgrade_schema(engine, MIGRATED_COMPONENT) == 1
    assert upgrade_schema(engine, MIGRATED_COMPONENT) == 1

    inspector = sqlalchemy.inspect(engine)
    assert inspector.has_table(SCHEMA_VERSION_TABLE)
    assert inspector.has_table("opentaxii_migration_test")
    with engine.connect() as connection:
        assert get_current_version(connection, MIGRATED_COMPONENT) == 1


def test_validate_schema_rejects_outdated_database():
    engine = sqlalchemy.create_engine("sqlite://")
    upgrade_schema(engine, OUTDATED_COMPONENT, target_version=0)

    with conditional_raises(SchemaOutOfDateError):
        validate_schema(engine, OUTDATED_COMPONENT)


def test_database_upgrade_uses_configured_sql_backend(tmp_path, capsys):
    db_path = tmp_path / "migration.db"
    config = {
        "auth_api": None,
        "taxii1": None,
        "taxii2": {
            "persistence_api": {
                "class": (
                    "opentaxii.persistence.sqldb.api.Taxii2SQLDatabaseAPI"
                ),
                "parameters": {
                    "db_connection": f"sqlite:///{db_path}",
                    "create_tables": True,
                    "upsert_batch_size": 10,
                },
            }
        },
    }

    with patch("opentaxii.cli.database.ServerConfig", return_value=config):
        assert database_upgrade([]) == 0

    output = capsys.readouterr().out
    assert "taxii2: version 2/2 (upgraded)" in output
    engine = sqlalchemy.create_engine(f"sqlite:///{db_path}")
    assert sqlalchemy.inspect(engine).has_table(SCHEMA_VERSION_TABLE)


def test_taxii2_upgrade_bootstraps_empty_database():
    engine = sqlalchemy.create_engine("sqlite://")

    assert upgrade_schema(engine, "taxii2") == 2

    inspector = sqlalchemy.inspect(engine)
    assert inspector.has_table(SCHEMA_VERSION_TABLE)
    assert inspector.has_table(taxii2models.Collection.__tablename__)
    assert inspector.has_table(taxii2models.AsyncQueueCollection.__tablename__)


def test_taxii2_upgrade_completes_partial_database():
    engine = sqlalchemy.create_engine("sqlite://")
    taxii2models.Base.metadata.create_all(
        engine,
        tables=(taxii2models.ApiRoot.__table__, taxii2models.Job.__table__),
    )

    assert upgrade_schema(engine, "taxii2") == 2

    inspector = sqlalchemy.inspect(engine)
    assert inspector.has_table(taxii2models.Collection.__tablename__)
    assert inspector.has_table(taxii2models.AsyncQueueCollection.__tablename__)


def test_taxii2_upgrade_adds_queue_tables_to_legacy_database():
    engine = sqlalchemy.create_engine("sqlite://")
    legacy_tables = (
        taxii2models.ApiRoot.__table__,
        taxii2models.Job.__table__,
        taxii2models.JobDetail.__table__,
        taxii2models.Collection.__table__,
        taxii2models.STIXObject.__table__,
    )
    taxii2models.Base.metadata.create_all(engine, tables=legacy_tables)

    assert upgrade_schema(engine, "taxii2") == 2

    inspector = sqlalchemy.inspect(engine)
    for model in (
        taxii2models.AsyncQueueCapacity,
        taxii2models.AsyncQueueCollection,
        taxii2models.AsyncQueueTask,
        taxii2models.AsyncQueuePayload,
        taxii2models.AsyncQueueFailure,
    ):
        assert inspector.has_table(model.__tablename__)


def test_taxii2_upgrade_adds_collection_pagination_index():
    engine = sqlalchemy.create_engine("sqlite://")
    taxii2models.Base.metadata.create_all(engine)
    index_name = "ix_opentaxii_stixobject_col_date_added_id"
    index = next(
        item
        for item in taxii2models.STIXObject.__table__.indexes
        if item.name == index_name
    )
    index.drop(bind=engine)

    assert index_name not in {
        item["name"]
        for item in sqlalchemy.inspect(engine).get_indexes(
            taxii2models.STIXObject.__tablename__
        )
    }

    assert upgrade_schema(engine, "taxii2") == 2
    assert index_name in {
        item["name"]
        for item in sqlalchemy.inspect(engine).get_indexes(
            taxii2models.STIXObject.__tablename__
        )
    }
