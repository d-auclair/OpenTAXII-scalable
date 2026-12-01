"""Database models for taxii2 entities."""

import datetime
import uuid

import sqlalchemy
from sqlalchemy import literal
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import relationship

from opentaxii.persistence.sqldb.common import GUID, UTCDateTime
from opentaxii.taxii2 import entities

Base = declarative_base()


class ApiRoot(Base):
    """Database equivalent of `entities.ApiRoot`."""

    __tablename__ = "opentaxii_api_root"

    id = sqlalchemy.Column(GUID, primary_key=True, default=uuid.uuid4)
    default = sqlalchemy.Column(sqlalchemy.Boolean, nullable=False)
    title = sqlalchemy.Column(sqlalchemy.String(100), nullable=False, index=True)
    description = sqlalchemy.Column(sqlalchemy.Text)
    is_public = sqlalchemy.Column(sqlalchemy.Boolean, nullable=False)

    collections = relationship("Collection", back_populates="api_root")

    def set_default(self, session: sqlalchemy.orm.Session):
        """Set this api root as default. Make sure there is always at most 1 default api root."""
        session.query(ApiRoot).filter(ApiRoot.default == literal(True)).update(
            {ApiRoot.default: literal(False)}
        )
        session.query(ApiRoot).filter(ApiRoot.id == self.id).update(
            {ApiRoot.default: literal(True)}
        )

    @classmethod
    def from_entity(cls, entity: entities.ApiRoot):
        """Generate database model from input entity."""
        return cls(**entity.to_dict())


class Job(Base):
    """Database equivalent of `entities.Job`."""

    __tablename__ = "opentaxii_job"

    id = sqlalchemy.Column(GUID, primary_key=True, default=uuid.uuid4)
    api_root_id = sqlalchemy.Column(
        GUID, sqlalchemy.ForeignKey("opentaxii_api_root.id", ondelete="CASCADE")
    )
    status = sqlalchemy.Column(
        sqlalchemy.Enum("pending", "complete", name="job_status_enum")
    )
    request_timestamp = sqlalchemy.Column(UTCDateTime, nullable=True)
    completed_timestamp = sqlalchemy.Column(UTCDateTime, nullable=True)
    total_count = sqlalchemy.Column(sqlalchemy.Integer, nullable=True)
    success_count = sqlalchemy.Column(sqlalchemy.Integer, nullable=True)
    failure_count = sqlalchemy.Column(sqlalchemy.Integer, nullable=True)
    pending_count = sqlalchemy.Column(sqlalchemy.Integer, nullable=True)

    details = relationship("JobDetail", back_populates="job")

    __table_args__ = (
        sqlalchemy.Index("ix_opentaxii_job_api_root_id_id", api_root_id, id),
    )

    @classmethod
    def cleanup(cls, session: sqlalchemy.orm.Session) -> int:
        """
        Remove jobs that are >24h old.

        :return: The number of removed jobs.
        """
        jobs = session.query(cls).filter(
            cls.completed_timestamp
            < (
                datetime.datetime.now(datetime.timezone.utc)
                - datetime.timedelta(hours=24)
            )
        )
        return jobs.delete()

    @classmethod
    def from_entity(cls, entity: entities.Job):
        """Generate database model from input entity."""
        kwargs = entity.to_dict()
        kwargs.pop("details")
        return cls(**kwargs)


class JobDetail(Base):
    """Database equivalent of `entities.JobDetail`."""

    __tablename__ = "opentaxii_job_detail"

    id = sqlalchemy.Column(GUID, primary_key=True, default=uuid.uuid4)
    job_id = sqlalchemy.Column(
        GUID, sqlalchemy.ForeignKey("opentaxii_job.id", ondelete="CASCADE"), index=True
    )
    stix_id = sqlalchemy.Column(sqlalchemy.String(100), index=True)
    version = sqlalchemy.Column(UTCDateTime)
    message = sqlalchemy.Column(sqlalchemy.Text)
    status = sqlalchemy.Column(
        sqlalchemy.Enum("success", "failure", "pending", name="job_detail_status_enum")
    )

    job = relationship("Job", back_populates="details")

    @classmethod
    def from_entity(cls, entity: entities.JobDetail):
        """Generate database model from input entity."""
        return cls(**entity.to_dict())


class Collection(Base):
    """Database equivalent of `entities.Collection`."""

    __tablename__ = "opentaxii_collection"

    id = sqlalchemy.Column(GUID, primary_key=True, default=uuid.uuid4)
    api_root_id = sqlalchemy.Column(
        GUID, sqlalchemy.ForeignKey("opentaxii_api_root.id", ondelete="CASCADE")
    )
    title = sqlalchemy.Column(sqlalchemy.String(100), nullable=False, index=True)
    description = sqlalchemy.Column(sqlalchemy.Text)
    alias = sqlalchemy.Column(sqlalchemy.String(100), nullable=True)
    is_public = sqlalchemy.Column(sqlalchemy.Boolean, nullable=False)
    is_public_write = sqlalchemy.Column(sqlalchemy.Boolean, nullable=False)

    api_root = relationship("ApiRoot", back_populates="collections")
    objects = relationship("STIXObject", back_populates="collection")

    __table_args__ = (sqlalchemy.UniqueConstraint(api_root_id, alias),)

    @classmethod
    def from_entity(cls, entity: entities.Collection):
        """Generate database model from input entity."""
        return cls(**entity.to_dict())


class STIXObject(Base):
    """Database equivalent of `entities.STIXObject`."""

    __tablename__ = "opentaxii_stixobject"

    pk = sqlalchemy.Column(GUID, primary_key=True, default=uuid.uuid4)
    id = sqlalchemy.Column(sqlalchemy.String(100), index=True)
    collection_id = sqlalchemy.Column(
        GUID,
        sqlalchemy.ForeignKey("opentaxii_collection.id", ondelete="CASCADE"),
        index=True,
    )
    type = sqlalchemy.Column(sqlalchemy.String(50), index=True)
    spec_version = sqlalchemy.Column(sqlalchemy.String(10), index=True)  # STIX version
    date_added = sqlalchemy.Column(UTCDateTime, index=True)
    version = sqlalchemy.Column(UTCDateTime, index=True)
    serialized_data = sqlalchemy.Column(sqlalchemy.JSON)

    collection = relationship("Collection", back_populates="objects")

    __table_args__ = (
        sqlalchemy.UniqueConstraint(collection_id, id, version),
        sqlalchemy.Index(
            "ix_opentaxii_stixobject_col_date_added_id", collection_id, date_added, id
        ),
    )

    @classmethod
    def from_entity(cls, entity: entities.STIXObject):
        """Generate database model from input entity."""
        return cls(**entity.to_dict())


class AsyncQueueCapacity(Base):
    """Global admission counters for the durable asynchronous queue."""

    __tablename__ = "opentaxii_async_queue_capacity"

    id = sqlalchemy.Column(sqlalchemy.Integer, primary_key=True)
    queued_bytes = sqlalchemy.Column(sqlalchemy.BigInteger, nullable=False, default=0)
    failed_bytes = sqlalchemy.Column(sqlalchemy.BigInteger, nullable=False, default=0)


class AsyncQueueCollection(Base):
    """Per-collection FIFO sequence and outstanding-task counter."""

    __tablename__ = "opentaxii_async_queue_collection"

    collection_id = sqlalchemy.Column(
        GUID,
        sqlalchemy.ForeignKey("opentaxii_collection.id", ondelete="CASCADE"),
        primary_key=True,
    )
    next_sequence = sqlalchemy.Column(sqlalchemy.BigInteger, nullable=False, default=0)
    outstanding_tasks = sqlalchemy.Column(
        sqlalchemy.Integer, nullable=False, default=0
    )


class AsyncQueueTask(Base):
    """A durable mutation and its worker lease/checkpoint state."""

    __tablename__ = "opentaxii_async_queue_task"

    id = sqlalchemy.Column(GUID, primary_key=True, default=uuid.uuid4)
    job_id = sqlalchemy.Column(
        GUID,
        sqlalchemy.ForeignKey("opentaxii_job.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
    )
    collection_id = sqlalchemy.Column(
        GUID,
        sqlalchemy.ForeignKey("opentaxii_collection.id"),
        nullable=False,
        index=True,
    )
    sequence = sqlalchemy.Column(sqlalchemy.BigInteger, nullable=False)
    operation = sqlalchemy.Column(sqlalchemy.String(16), nullable=False)
    state = sqlalchemy.Column(sqlalchemy.String(16), nullable=False, index=True)
    payload_size = sqlalchemy.Column(sqlalchemy.BigInteger, nullable=False)
    record_count = sqlalchemy.Column(sqlalchemy.Integer, nullable=False)
    checkpoint = sqlalchemy.Column(sqlalchemy.Integer, nullable=False, default=0)
    affected_count = sqlalchemy.Column(sqlalchemy.Integer, nullable=False, default=0)
    attempt_count = sqlalchemy.Column(sqlalchemy.Integer, nullable=False, default=0)
    queued_at = sqlalchemy.Column(UTCDateTime, nullable=False, index=True)
    started_at = sqlalchemy.Column(UTCDateTime)
    completed_at = sqlalchemy.Column(UTCDateTime, index=True)
    available_at = sqlalchemy.Column(UTCDateTime, nullable=False, index=True)
    lease_owner = sqlalchemy.Column(sqlalchemy.String(200))
    lease_token = sqlalchemy.Column(GUID)
    lease_until = sqlalchemy.Column(UTCDateTime, index=True)
    last_error = sqlalchemy.Column(sqlalchemy.Text)

    __table_args__ = (
        sqlalchemy.UniqueConstraint(collection_id, sequence),
        sqlalchemy.Index(
            "ix_opentaxii_async_queue_claim",
            state,
            available_at,
            queued_at,
        ),
    )


class AsyncQueuePayload(Base):
    """Opaque request payload kept separately for immediate terminal cleanup."""

    __tablename__ = "opentaxii_async_queue_payload"

    task_id = sqlalchemy.Column(
        GUID,
        sqlalchemy.ForeignKey("opentaxii_async_queue_task.id", ondelete="CASCADE"),
        primary_key=True,
    )
    payload = sqlalchemy.Column(sqlalchemy.LargeBinary, nullable=False)


class AsyncQueueFailure(Base):
    """Terminal-failure archive; metadata remains if payload retention expires."""

    __tablename__ = "opentaxii_async_queue_failure"

    id = sqlalchemy.Column(GUID, primary_key=True)
    job_id = sqlalchemy.Column(GUID, nullable=False, index=True)
    collection_id = sqlalchemy.Column(GUID, nullable=False, index=True)
    operation = sqlalchemy.Column(sqlalchemy.String(16), nullable=False)
    payload = sqlalchemy.Column(sqlalchemy.LargeBinary)
    payload_size = sqlalchemy.Column(sqlalchemy.BigInteger, nullable=False, default=0)
    record_count = sqlalchemy.Column(sqlalchemy.Integer, nullable=False)
    checkpoint = sqlalchemy.Column(sqlalchemy.Integer, nullable=False)
    affected_count = sqlalchemy.Column(sqlalchemy.Integer, nullable=False, default=0)
    attempt_count = sqlalchemy.Column(sqlalchemy.Integer, nullable=False, default=0)
    queued_at = sqlalchemy.Column(UTCDateTime, nullable=False)
    started_at = sqlalchemy.Column(UTCDateTime)
    failed_at = sqlalchemy.Column(UTCDateTime, nullable=False, index=True)
    error = sqlalchemy.Column(sqlalchemy.Text, nullable=False)
