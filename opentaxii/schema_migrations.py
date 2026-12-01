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
