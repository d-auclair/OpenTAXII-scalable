"""Ordered OpenTAXII schema migrations.

The legacy schema is version zero. New migrations are registered here with
``opentaxii.schema.register_migration`` so existing installations can be
upgraded without treating SQLAlchemy ``create_all`` as a migration mechanism.
"""

import sqlalchemy

from opentaxii.persistence.sqldb import taxii2models
from opentaxii.schema import register_migration


@register_migration("taxii2", 1, "durable async mutation queue")
def create_taxii2_async_queue(connection):
    """Create durable queue/archive tables and initialize global counters."""

    # A migration-only deployment step may run against a completely empty
    # database before create_all() establishes the legacy/base tables. Queue
    # tables reference collections and jobs, so PostgreSQL cannot create them
    # until that baseline exists. The application startup path creates all
    # current model tables together, including these queue tables.
    baseline_tables = (
        taxii2models.ApiRoot.__table__,
        taxii2models.Job.__table__,
        taxii2models.JobDetail.__table__,
        taxii2models.Collection.__table__,
        taxii2models.STIXObject.__table__,
    )
    inspector = sqlalchemy.inspect(connection)
    if not any(inspector.has_table(table.name) for table in baseline_tables):
        return

    table_names = (
        "opentaxii_async_queue_capacity",
        "opentaxii_async_queue_collection",
        "opentaxii_async_queue_task",
        "opentaxii_async_queue_payload",
        "opentaxii_async_queue_failure",
    )
    for table_name in table_names:
        taxii2models.Base.metadata.tables[table_name].create(
            bind=connection, checkfirst=True
        )

    capacity = taxii2models.AsyncQueueCapacity.__table__
    exists = connection.execute(
        sqlalchemy.select(capacity.c.id).where(capacity.c.id == 1)
    ).scalar()
    if exists is None:
        connection.execute(
            capacity.insert().values(id=1, queued_bytes=0, failed_bytes=0)
        )


@register_migration("taxii2", 2, "STIX collection pagination index")
def create_taxii2_collection_pagination_index(connection):
    """Add the compound index required by collection object pagination."""

    table = taxii2models.STIXObject.__table__
    # A migration-only invocation against an entirely empty database applies
    # before create_all() establishes the legacy/base tables. In that case the
    # model creates this index together with the table at application startup.
    if not sqlalchemy.inspect(connection).has_table(table.name):
        return

    index_name = "ix_opentaxii_stixobject_col_date_added_id"
    index = next(item for item in table.indexes if item.name == index_name)
    index.create(bind=connection, checkfirst=True)
