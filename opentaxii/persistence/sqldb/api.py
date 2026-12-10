import base64
import datetime
import hashlib
import json
import select as select_module
import socket
import threading
import time
import uuid
from functools import reduce
from typing import Dict, Iterator, List, Optional, Tuple, no_type_check

import six
import sqlalchemy
import structlog
from sqlalchemy import and_, func, literal, or_
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Query, Session, aliased, load_only

from opentaxii.common.sqldb import BaseSQLDatabaseAPI
from opentaxii.persistence import (
    OpenTAXII2PersistenceAPI,
    OpenTAXIIPersistenceAPI,
    STIXObjectStream,
)
from opentaxii.persistence.async_queue import AsyncQueueFull, AsyncQueueLeaseLost
from opentaxii.persistence.sqldb import taxii2models
from opentaxii.taxii2 import entities
from opentaxii.taxii2.http import UuidJsonEncoder
from opentaxii.taxii2.utils import get_object_version
from opentaxii.taxii2.validation import validate_envelope

from . import converters as conv
from .models import (
    Base,
    ContentBlock,
    DataCollection,
    InboxMessage,
    ResultSet,
    Service,
    Subscription,
)

__all__ = ["SQLDatabaseAPI", "Taxii2SQLDatabaseAPI"]

log = structlog.getLogger(__name__)

YIELD_PER_SIZE = 100
DEFAULT_UPSERT_BATCH_SIZE = 1000
DEFAULT_DELETE_BATCH_SIZE = 400
DEFAULT_STREAM_OBJECTS_BATCH_SIZE = 16384
DEFAULT_PAGE_OBJECTS_BATCH_SIZE = 10
DEFAULT_STREAM_IDLE_TRANSACTION_TIMEOUT_SECONDS = 900
DEFAULT_POSTGRESQL_DISABLE_INCREMENTAL_SORT = True
DEFAULT_MAX_PAGE_BYTES = 25 * 1024 * 1024
DEFAULT_ASYNC_QUEUE = {
    "enabled": False,
    "workers": 2,
    "max_tasks_per_worker": 25,
    "depth": 16,
    "max_queued_bytes": 10 * 1024 * 1024 * 1024,
    "lease_seconds": 900,
    "renewal_seconds": 180,
    "poll_interval_seconds": 15,
    "retry_after_seconds": 60,
    "max_attempts": 3,
    "max_retry_delay_seconds": 300,
    "status_retention_hours": 24,
    "failure_retention_hours": 168,
    "max_failure_bytes": 10 * 1024 * 1024 * 1024,
}


class SQLDatabaseAPI(BaseSQLDatabaseAPI, OpenTAXIIPersistenceAPI):
    """SQL database implementation of OpenTAXII Persistence API.

    Implementation will work with any DB supported by SQLAlchemy package.

    Note: this implementation ignores ``context.account`` and does not have
    any access rules.

    :param str db_connection: a string that indicates database dialect and
                          connection arguments that will be passed directly
                          to :func:`~sqlalchemy.engine.create_engine` method.

    :param bool create_tables=False: if True, tables will be created in the DB.

    :param engine_parameters=None: if defined, these arguments would be passed
        to sqlalchemy.create_engine
    """

    BASEMODEL = Base
    SCHEMA_COMPONENT = "taxii1"

    def _read(self, callback):
        try:
            return callback()
        finally:
            self.db.session.remove()

    def get_services(self, collection_id=None):
        def _callback():
            if collection_id:
                collection = self.db.session.query(DataCollection).get(collection_id)
                services = collection.services
            else:
                services = self.db.session.query(Service).all()
            return [conv.to_service_entity(s) for s in services]

        return self._read(_callback)

    def get_service(self, service_id):
        return self._read(
            lambda: conv.to_service_entity(self.db.session.query(Service).get(service_id))
        )

    def update_service(self, obj):
        service = self.db.session.query(Service).get(obj.id) if obj.id else None
        if service:
            service.type = obj.type
            service.properties = obj.properties
        else:
            service = Service(  # type: ignore[misc]
                id=obj.id, type=obj.type, properties=obj.properties
            )
        self.db.session.add(service)
        self._commit_with_retry()
        return conv.to_service_entity(service)

    def create_service(self, entity):
        return self.update_service(entity)

    def get_collections(self, service_id=None):
        def _callback():
            if service_id:
                service = self.db.session.query(Service).get(service_id)
                collections = service.collections
            else:
                collections = self.db.session.query(DataCollection).all()
            return [conv.to_collection_entity(c) for c in collections]

        return self._read(_callback)

    def get_collection(self, name, service_id=None):
        def _callback():
            if service_id:
                collection = (
                    self.db.session.query(DataCollection)
                    .join(Service.collections)
                    .filter(Service.id == service_id)
                    .filter(DataCollection.name == name)
                    .one_or_none()
                )
            else:
                collection = (
                    self.db.session.query(DataCollection)
                    .filter(DataCollection.name == name)
                    .one_or_none()
                )
            if collection:
                return conv.to_collection_entity(collection)

        return self._read(_callback)

    def update_collection(self, entity):
        _bindings = conv.serialize_content_bindings(entity.supported_content)
        collection = self.db.session.query(DataCollection).get(entity.id)
        if not collection:
            raise ValueError("DataCollection with id {} is not found".format(entity.id))
        collection.name = entity.name
        collection.type = entity.type
        collection.description = entity.description
        collection.available = entity.available
        collection.accept_all_content = entity.accept_all_content
        collection.bindings = _bindings
        self._commit_with_retry()
        return conv.to_collection_entity(collection)

    def delete_collection(self, collection_name):
        collection = (
            self.db.session.query(DataCollection)
            .filter(DataCollection.name == collection_name)
            .one()
        )
        self.db.session.delete(collection)
        self._commit_with_retry()

    def delete_service(self, service_id):
        service = self.db.session.query(Service).get(service_id)
        self.db.session.delete(service)
        self._commit_with_retry()

    def _get_content_query(
        self,
        collection_id=None,
        start_time=None,
        end_time=None,
        bindings=None,
        count=False,
    ):
        if count:
            query = self.db.session.query(func.count(ContentBlock.id))
        else:
            query = self.db.session.query(ContentBlock).order_by(
                ContentBlock.timestamp_label.asc()
            )

        if collection_id:
            query = query.join(ContentBlock.collections).filter(
                DataCollection.id == collection_id
            )

        if start_time:
            query = query.filter(ContentBlock.timestamp_label > start_time)

        if end_time:
            query = query.filter(ContentBlock.timestamp_label <= end_time)

        if bindings:
            criteria = []
            for binding in bindings:
                if binding.subtypes:
                    criterion = and_(
                        ContentBlock.binding_id == binding.binding,
                        ContentBlock.binding_subtype.in_(binding.subtypes),
                    )
                else:
                    criterion = ContentBlock.binding_id == binding.binding
                criteria.append(criterion)

            query = query.filter(or_(*criteria))

        return query

    def get_content_blocks_count(
        self, collection_id=None, start_time=None, end_time=None, bindings=None
    ):

        query = self._get_content_query(
            collection_id=collection_id,
            start_time=start_time,
            end_time=end_time,
            bindings=bindings,
            count=True,
        )

        return query.scalar()

    def get_content_blocks(
        self,
        collection_id=None,
        start_time=None,
        end_time=None,
        bindings=None,
        offset=0,
        limit=None,
    ):

        query = self._get_content_query(
            collection_id=collection_id,
            start_time=start_time,
            end_time=end_time,
            bindings=bindings,
        )

        query = query.offset(offset)
        if limit:
            query = query.limit(limit)

        return [
            conv.to_block_entity(block) for block in query.yield_per(YIELD_PER_SIZE)
        ]

    def create_collection(self, entity):

        _bindings = conv.serialize_content_bindings(entity.supported_content)

        collection = DataCollection(
            name=entity.name,
            type=entity.type,
            description=entity.description,
            available=entity.available,
            accept_all_content=entity.accept_all_content,
            bindings=_bindings,
        )

        self.db.session.add(collection)
        self._commit_with_retry()

        return conv.to_collection_entity(collection)

    def set_collection_services(self, collection_id, service_ids):
        collection = self.db.session.query(DataCollection).get(collection_id)
        if not collection:
            raise ValueError(
                "Collection with id {} does not exist".format(collection_id)
            )
        services = (
            self.db.session.query(Service).filter(Service.id.in_(service_ids)).all()
            if service_ids
            else []
        )
        missing_services = set(service_ids) - {s.id for s in services}
        if missing_services:
            raise ValueError(
                "Services with ids {} do not exist".format(missing_services)
            )
        collection.services = services
        self.db.session.add(collection)
        self._commit_with_retry()
        log.debug(
            "collection.services_set",
            id=collection.id,
            name=collection.name,
            services=service_ids,
        )

    def create_inbox_message(self, entity):

        if entity.destination_collections:
            names = json.dumps(entity.destination_collections)
        else:
            names = None

        begin = entity.exclusive_begin_timestamp_label
        end = entity.inclusive_end_timestamp_label

        content = (
            entity.original_message.encode("utf-8")
            if isinstance(entity.original_message, six.string_types)
            else entity.original_message
        )

        message = InboxMessage(
            message_id=entity.message_id,
            original_message=content,
            content_block_count=entity.content_block_count,
            destination_collections=names,
            service_id=entity.service_id,
            result_id=entity.result_id,
            record_count=entity.record_count,
            partial_count=entity.partial_count,
            subscription_collection_name=entity.subscription_collection_name,
            subscription_id=entity.subscription_id,
            exclusive_begin_timestamp_label=begin,
            inclusive_end_timestamp_label=end,
        )

        self.db.session.add(message)
        self._commit_with_retry()

        return conv.to_inbox_message_entity(message)

    def create_content_block(self, entity, collection_ids=None, service_id=None):

        if entity.content_binding:
            binding = entity.content_binding.binding
            subtype = (
                entity.content_binding.subtypes[0]
                if entity.content_binding.subtypes
                else None
            )
        else:
            binding = None
            subtype = None

        content = (
            entity.content.encode("utf-8")
            if isinstance(entity.content, six.string_types)
            else entity.content
        )

        content = ContentBlock(
            timestamp_label=entity.timestamp_label,
            inbox_message_id=entity.inbox_message_id,
            content=content,
            binding_id=binding,
            binding_subtype=subtype,
        )

        self.db.session.add(content)
        self._commit_with_retry()

        if collection_ids:
            self._attach_content_to_collections(content, collection_ids)

        return conv.to_block_entity(content)

    def _attach_content_to_collections(self, content_block, collection_ids):

        if not collection_ids:
            return

        criteria = DataCollection.id.in_(collection_ids)
        new_collections = self.db.session.query(DataCollection).filter(criteria)

        content_block.collections.extend(new_collections)

        self.db.session.add(content_block)

        log.debug(
            "Content block added to collections",
            content_block=content_block.id,
            collections=new_collections.count(),
        )

        self._commit_with_retry()

    def create_result_set(self, entity):

        _bindings = conv.serialize_content_bindings(entity.content_bindings)

        result_set = ResultSet(
            id=entity.id,
            collection_id=entity.collection_id,
            bindings=_bindings,
            begin_time=entity.timeframe[0],
            end_time=entity.timeframe[1],
        )

        self.db.session.add(result_set)
        self._commit_with_retry()

        return conv.to_result_set_entity(result_set)

    def get_result_set(self, result_set_id):
        result_set = self.db.session.query(ResultSet).get(result_set_id)
        return conv.to_result_set_entity(result_set)

    def get_subscription(self, subscription_id):
        s = self.db.session.query(Subscription).get(subscription_id)
        return conv.to_subscription_entity(s)

    def get_subscriptions(self, service_id):
        service = self.db.session.query(Service).get(service_id)
        return [conv.to_subscription_entity(s) for s in service.subscriptions]

    def update_subscription(self, entity):

        if entity.params:
            params = dict(
                response_type=entity.params.response_type,
                content_bindings=conv.serialize_content_bindings(
                    entity.params.content_bindings
                ),
            )
        else:
            params = {}

        subscription = (
            self.db.session.query(Subscription).get(entity.subscription_id)
            if entity.subscription_id
            else None
        )

        if subscription:
            subscription.collection_id = entity.collection_id
            subscription.params = json.dumps(params)
            subscription.status = entity.status
            subscription.service_id = entity.service_id
        else:
            subscription = Subscription(
                id=entity.subscription_id,
                collection_id=entity.collection_id,
                params=json.dumps(params),
                status=entity.status,
                service_id=entity.service_id,
            )

        self.db.session.add(subscription)
        self._commit_with_retry()

        log.debug(
            "subscription.updated",
            subscription=subscription.id,
            collection=subscription.collection_id,
            status=subscription.status,
        )

        return conv.to_subscription_entity(subscription)

    def create_subscription(self, entity):
        return self.update_subscription(entity)

    def delete_content_blocks(
        self, collection_name, start_time, end_time=None, with_messages=False
    ):

        collection = (
            self.db.session.query(DataCollection)
            .filter_by(name=collection_name)
            .one_or_none()
        )

        if not collection:
            raise ValueError(
                "Collection with name '{}' does not exist".format(collection_name)
            )

        content_blocks_query = (
            self.db.session.query(ContentBlock.id)
            .join(DataCollection.content_blocks)  # type: ignore[attr-defined]
            .filter(DataCollection.id == collection.id)
            .filter(ContentBlock.timestamp_label > start_time)
        )

        if end_time:
            content_blocks_query = content_blocks_query.filter(
                ContentBlock.timestamp_label <= end_time
            )

        inbox_messages_query = (
            self.db.session.query(InboxMessage.id)
            .join(ContentBlock, ContentBlock.inbox_message_id == InboxMessage.id)
            .filter(ContentBlock.id.in_(content_blocks_query.subquery()))
        )

        if with_messages:
            (
                self.db.session.query(InboxMessage)
                .filter(
                    InboxMessage.id.in_(
                        self.db.session.query(inbox_messages_query.subquery(name="ids"))
                    )
                )
                .delete(synchronize_session=False)
            )

        counter = (
            self.db.session.query(ContentBlock)
            .filter(
                ContentBlock.id.in_(
                    self.db.session.query(content_blocks_query.subquery(name="ids"))
                )
            )
            .delete(synchronize_session=False)
        )

        collection.volume = (
            self.db.session.query(func.count(ContentBlock.id))
            .join(ContentBlock.collections)
            .filter(DataCollection.id == collection.id)
        ).scalar()

        self._commit_with_retry()

        return counter


class Taxii2SQLDatabaseAPI(BaseSQLDatabaseAPI, OpenTAXII2PersistenceAPI):
    BASEMODEL = taxii2models.Base
    SCHEMA_COMPONENT = "taxii2"

    def __init__(
        self,
        db_connection,
        create_tables=False,
        upsert_batch_size=DEFAULT_UPSERT_BATCH_SIZE,
        delete_batch_size=DEFAULT_DELETE_BATCH_SIZE,
        stream_objects_batch_size=DEFAULT_STREAM_OBJECTS_BATCH_SIZE,
        page_objects_batch_size=DEFAULT_PAGE_OBJECTS_BATCH_SIZE,
        stream_idle_transaction_timeout_seconds=(
            DEFAULT_STREAM_IDLE_TRANSACTION_TIMEOUT_SECONDS
        ),
        postgresql_disable_incremental_sort=(
            DEFAULT_POSTGRESQL_DISABLE_INCREMENTAL_SORT
        ),
        max_page_bytes=DEFAULT_MAX_PAGE_BYTES,
        only_keep_latest_version=False,
        async_queue=None,
        verify_indexes=True,
        require_indexes=False,
        **engine_parameters,
    ):
        super().__init__(db_connection, create_tables, **engine_parameters)
        self.upsert_batch_size = max(1, int(upsert_batch_size))
        self.delete_batch_size = max(1, int(delete_batch_size))
        self.stream_objects_batch_size = max(1, int(stream_objects_batch_size))
        self.page_objects_batch_size = max(1, int(page_objects_batch_size))
        self.stream_idle_transaction_timeout_seconds = max(
            0, int(stream_idle_transaction_timeout_seconds)
        )
        self.postgresql_disable_incremental_sort = bool(
            postgresql_disable_incremental_sort
        )
        self.max_page_bytes = max(0, int(max_page_bytes))
        self.only_keep_latest_version = bool(only_keep_latest_version)
        self.async_allow_custom_properties = True
        self.configure_async_queue(async_queue or {})
        if verify_indexes:
            self._verify_required_indexes(require_indexes=bool(require_indexes))

    def configure_async_queue(self, settings=None):
        """Apply normalized durable-queue settings from server configuration."""

        configured = dict(DEFAULT_ASYNC_QUEUE)
        configured.update(settings or {})
        configured["enabled"] = bool(configured["enabled"])
        for key in configured.keys() - {"enabled"}:
            configured[key] = max(1, int(configured[key]))
        self.async_queue = configured

    def _verify_required_indexes(self, require_indexes: bool = False) -> None:
        """Check indexes required by pagination, latest-version reads and upserts."""
        inspector = sqlalchemy.inspect(self.db.engine)
        table_name = taxii2models.STIXObject.__tablename__
        available = {
            tuple(index.get("column_names") or ())
            for index in inspector.get_indexes(table_name)
        }
        available.update(
            tuple(constraint.get("column_names") or ())
            for constraint in inspector.get_unique_constraints(table_name)
        )
        required = {
            ("collection_id", "date_added", "id"),
            ("collection_id", "id", "version"),
        }
        missing = sorted(required - available)
        if not missing:
            log.info("taxii2.database.indexes_verified", table=table_name)
            return
        log.error(
            "taxii2.database.indexes_missing",
            table=table_name,
            missing=[list(columns) for columns in missing],
        )
        if require_indexes:
            raise RuntimeError(
                f"Missing required indexes on {table_name}: "
                + ", ".join("(" + ", ".join(columns) + ")" for columns in missing)
            )

    @staticmethod
    def _advisory_lock_key(collection_id: uuid.UUID, object_id: str) -> int:
        value = f"{collection_id}:{object_id}".encode("utf-8")
        digest = hashlib.blake2b(value, digest_size=8).digest()
        return int.from_bytes(digest, "big", signed=True)

    def _lock_objects(self, collection_id: uuid.UUID, object_ids: List[str]) -> None:
        """Serialize overlapping writes while preserving PostgreSQL concurrency."""
        object_ids = sorted(set(object_ids))
        if not object_ids:
            return
        if self.db.engine.dialect.name == "postgresql":
            lock_keys = sorted(
                self._advisory_lock_key(collection_id, object_id)
                for object_id in object_ids
            )
            for start in range(0, len(lock_keys), self.delete_batch_size):
                batch = lock_keys[start : start + self.delete_batch_size]
                locks = sqlalchemy.values(
                    sqlalchemy.column("lock_key", sqlalchemy.BigInteger), name="locks"
                ).data([(key,) for key in batch])
                statement = (
                    sqlalchemy.select(func.pg_advisory_xact_lock(locks.c.lock_key))
                    .select_from(locks)
                    .order_by(locks.c.lock_key)
                )
                self.db.session.execute(statement).all()
            return

        # MySQL and other backends get a portable collection-level lock. SQLite
        # ignores FOR UPDATE but serializes writers itself.
        (
            self.db.session.query(taxii2models.Collection.id)
            .filter(taxii2models.Collection.id == collection_id)
            .with_for_update()
            .one()
        )

    def _insert_stix_rows(self, rows: List[Dict]) -> None:
        """Insert object rows idempotently using the best available dialect path."""
        if not rows:
            return
        table = taxii2models.STIXObject.__table__
        dialect = self.db.engine.dialect.name
        if dialect == "postgresql":
            statement = pg_insert(table).on_conflict_do_nothing(
                index_elements=["id", "collection_id", "version"]
            )
            self.db.session.execute(statement, rows)
            return
        if dialect == "sqlite":
            statement = sqlite_insert(table).on_conflict_do_nothing(
                index_elements=["id", "collection_id", "version"]
            )
            self.db.session.execute(statement, rows)
            return
        if dialect in ("mysql", "mariadb"):
            statement = mysql_insert(table)
            statement = statement.on_duplicate_key_update(id=statement.inserted.id)
            self.db.session.execute(statement, rows)
            return

        # Portable fallback. The write lock prevents another application worker
        # from inserting the same keys between this lookup and the insert.
        collection_id = rows[0]["collection_id"]
        ids = sorted({row["id"] for row in rows})
        existing = {
            (object_id, version)
            for object_id, version in (
                self.db.session.query(
                    taxii2models.STIXObject.id,
                    taxii2models.STIXObject.version,
                )
                .filter(
                    taxii2models.STIXObject.collection_id == collection_id,
                    taxii2models.STIXObject.id.in_(ids),
                )
                .all()
            )
        }
        missing_by_key = {}
        for row in rows:
            key = (row["id"], row["version"])
            if key not in existing:
                missing_by_key.setdefault(key, row)
        missing = list(missing_by_key.values())
        if missing:
            self.db.session.execute(table.insert(), missing)

    def _prune_old_versions(
        self, collection_id: uuid.UUID, object_ids: List[str]
    ) -> int:
        """Delete all but the database-wide newest version in set-based batches."""
        if not self.only_keep_latest_version:
            # Keep deletion impossible outside the explicitly configured
            # latest-only path, even if a future caller omits its own guard.
            return 0
        deleted = 0
        object_ids = sorted(set(object_ids))
        table = taxii2models.STIXObject.__table__
        for start in range(0, len(object_ids), self.delete_batch_size):
            batch = object_ids[start : start + self.delete_batch_size]
            if self.db.engine.dialect.name == "postgresql":
                candidate = table.alias("latest_stix")
                latest_version = (
                    sqlalchemy.select(func.max(candidate.c.version))
                    .where(
                        candidate.c.collection_id == table.c.collection_id,
                        candidate.c.id == table.c.id,
                    )
                    .scalar_subquery()
                )
                statement = table.delete().where(
                    table.c.collection_id == collection_id,
                    table.c.id.in_(batch),
                    table.c.version < latest_version,
                )
                result = self.db.session.execute(statement)
                deleted += max(0, result.rowcount or 0)
                continue

            latest_versions = (
                self.db.session.query(
                    taxii2models.STIXObject.id,
                    func.max(taxii2models.STIXObject.version),
                )
                .filter(
                    taxii2models.STIXObject.collection_id == collection_id,
                    taxii2models.STIXObject.id.in_(batch),
                )
                .group_by(taxii2models.STIXObject.id)
                .all()
            )
            older = [
                and_(
                    taxii2models.STIXObject.id == object_id,
                    taxii2models.STIXObject.version < latest_version,
                )
                for object_id, latest_version in latest_versions
            ]
            if older:
                deleted += (
                    self.db.session.query(taxii2models.STIXObject)
                    .filter(
                        taxii2models.STIXObject.collection_id == collection_id,
                        or_(*older),
                    )
                    .delete(synchronize_session=False)
                )
        return deleted

    @staticmethod
    def get_next_param(kwargs: Dict) -> str:
        """
        Get value for `next` based on :class:`Dict` instance.

        :param :class:`Dict` kwargs: The dict to base the `next` param on

        :return: The value to use as `next` param
        :rtype: str
        """
        return base64.b64encode(
            f"{kwargs['date_added'].isoformat()}|{kwargs['id']}".encode("utf-8")
        ).decode()

    @staticmethod
    def parse_next_param(next_param: str) -> Dict:
        """
        Parse provided `next_param` into kwargs to be used to filter stix objects.
        """
        date_added_str, obj_id = (
            base64.b64decode(next_param.encode()).decode().split("|")
        )
        date_added = datetime.datetime.strptime(
            date_added_str.split("+")[0], "%Y-%m-%dT%H:%M:%S.%f"
        ).replace(tzinfo=datetime.timezone.utc)
        return {"id": obj_id, "date_added": date_added}

    def get_api_roots(self) -> List[entities.ApiRoot]:
        query = self.db.session.query(taxii2models.ApiRoot).order_by("title")
        return [
            entities.ApiRoot(
                id=obj.id,
                default=obj.default,
                title=obj.title,
                description=obj.description,
                is_public=obj.is_public,
            )
            for obj in query.all()
        ]

    def get_api_root(self, api_root_id: uuid.UUID) -> Optional[entities.ApiRoot]:
        api_root = (
            self.db.session.query(taxii2models.ApiRoot)
            .filter(taxii2models.ApiRoot.id == api_root_id)
            .one_or_none()
        )
        if api_root:
            return entities.ApiRoot(
                id=api_root.id,
                default=api_root.default,
                title=api_root.title,
                description=api_root.description,
                is_public=api_root.is_public,
            )
        else:
            return None

    def add_api_root(
        self,
        title: str,
        description: Optional[str] = None,
        default: bool = False,
        is_public: bool = False,
        api_root_id: Optional[str] = None,
    ) -> entities.ApiRoot:
        """
        Add a new api root.

        :param str title: Title of the new api root
        :param str description: [Optional] Description of the new api root
        :param bool default: [Optional, False] If the new api should be the
            default
        :param bool is_public: whether this is a publicly readable API root
        :param api_root_id: The UUID to assign else a UUID4 is generated

        :return: The added ApiRoot entity.
        """
        api_root = taxii2models.ApiRoot(
            id=api_root_id,
            title=title,
            description=description,
            default=default,
            is_public=is_public,
        )
        self.db.session.add(api_root)
        self._commit_with_retry()
        if default:
            api_root.set_default(self.db.session)
        return entities.ApiRoot(
            id=api_root.id,
            default=api_root.default,
            title=api_root.title,
            description=api_root.description,
            is_public=is_public,
        )

    @no_type_check  # taxii2models.Job has too many None allowance
    def _job_and_details_to_entity(
        self, job: taxii2models.Job, job_details: List[taxii2models.JobDetail]
    ) -> entities.Job:
        job_entity = entities.Job(
            id=job.id,
            api_root_id=job.api_root_id,
            status=job.status,
            request_timestamp=job.request_timestamp,
            completed_timestamp=job.completed_timestamp,
            total_count=job.total_count,
            success_count=job.success_count,
            failure_count=job.failure_count,
            pending_count=job.pending_count,
        )
        for job_detail in job_details:
            getattr(job_entity.details, job_detail.status).append(
                entities.JobDetail(
                    id=job_detail.id,
                    job_id=job_detail.job_id,
                    stix_id=job_detail.stix_id,
                    version=job_detail.version,
                    message=job_detail.message,
                    status=job_detail.status,
                )
            )
        return job_entity

    def get_job_and_details(
        self, api_root_id: uuid.UUID, job_id: uuid.UUID
    ) -> Optional[entities.Job]:
        job = (
            self.db.session.query(taxii2models.Job)
            .filter(
                taxii2models.Job.api_root_id == api_root_id,
                taxii2models.Job.id == job_id,
            )
            .one_or_none()
        )
        if job is None:
            return None
        job_details = (
            self.db.session.query(taxii2models.JobDetail)
            .filter(
                taxii2models.JobDetail.job_id == job_id,
            )
            .order_by(taxii2models.JobDetail.stix_id)
            .all()
        )
        job_entity = self._job_and_details_to_entity(job, job_details)
        return job_entity

    def job_cleanup(self) -> int:
        """
        Remove jobs that are >24h old.

        :return: The number of removed jobs.
        """
        return taxii2models.Job.cleanup(self.db.session)

    def get_collections(self, api_root_id: uuid.UUID) -> List[entities.Collection]:
        """Get a list of collections from the database"""
        query = (
            self.db.session.query(taxii2models.Collection)
            .filter(taxii2models.Collection.api_root_id == api_root_id)
            .order_by(taxii2models.Collection.title)
        )
        return [
            entities.Collection(
                id=obj.id,
                api_root_id=obj.api_root_id,
                title=obj.title,
                description=obj.description,
                alias=obj.alias,
                is_public=obj.is_public,
                is_public_write=obj.is_public_write,
            )
            for obj in query.all()
        ]

    def get_collection(
        self, api_root_id: uuid.UUID, collection_id_or_alias: str
    ) -> Optional[entities.Collection]:
        """Get a collection from the database"""
        id_or_alias_filter = taxii2models.Collection.alias == collection_id_or_alias
        try:
            uuid.UUID(collection_id_or_alias)
        except ValueError:
            pass
        else:
            id_or_alias_filter |= taxii2models.Collection.id == collection_id_or_alias
        obj = (
            self.db.session.query(taxii2models.Collection)
            .filter(
                taxii2models.Collection.api_root_id == api_root_id,
                id_or_alias_filter,
            )
            .one_or_none()
        )
        if obj is None:
            return None
        return entities.Collection(
            id=obj.id,
            api_root_id=obj.api_root_id,
            title=obj.title,
            description=obj.description,
            alias=obj.alias,
            is_public=obj.is_public,
            is_public_write=obj.is_public_write,
        )

    def add_collection(
        self,
        api_root_id: str,
        title: str,
        description: Optional[str] = None,
        alias: Optional[str] = None,
        is_public: bool = False,
        is_public_write: bool = False,
    ) -> entities.Collection:
        """
        Add a new collection.

        :param api_root_id: ID of the api root the new collection is part of
        :param title: Title of the new collection
        :param description: [Optional] Description of the new collection
        :param alias: [Optional] Alias of the new collection
        :param is_public: [Optional] Whether collection should be publicly
            readable
        :param is_public_write: [Optional] Whether collection should be
            publicly writable

        :return: The added Collection entity.
        """
        collection = taxii2models.Collection(
            api_root_id=api_root_id,
            title=title,
            description=description,
            alias=alias,
            is_public=is_public,
            is_public_write=is_public_write,
        )
        self.db.session.add(collection)
        self._commit_with_retry()

        return entities.Collection(
            id=collection.id,
            api_root_id=collection.api_root_id,  # type: ignore[arg-type]
            title=collection.title,
            description=collection.description,  # type: ignore[arg-type]
            alias=collection.alias,
            is_public=collection.is_public,
            is_public_write=collection.is_public_write,
        )

    def _objects_query(
        self,
        collection_id: uuid.UUID,
        ordered: bool,
        session: Optional[Session] = None,
    ) -> Query:
        session = session or self.db.session
        query = session.query(taxii2models.STIXObject).filter(
            taxii2models.STIXObject.collection_id == collection_id,
        )
        if ordered:
            query = query.order_by(
                taxii2models.STIXObject.collection_id,
                taxii2models.STIXObject.date_added,
                taxii2models.STIXObject.id,
            )
        return query

    def _apply_added_after(
        self, query: Query, added_after: Optional[datetime.datetime] = None
    ) -> Query:
        if added_after is not None:
            query = query.filter(taxii2models.STIXObject.date_added > added_after)
        return query

    def _apply_next_kwargs(
        self,
        query: Query,
        collection_id: uuid.UUID,
        next_kwargs: Optional[Dict] = None,
    ) -> Query:
        if next_kwargs is not None:
            query = query.filter(
                sqlalchemy.tuple_(
                    taxii2models.STIXObject.collection_id,
                    taxii2models.STIXObject.date_added,
                    taxii2models.STIXObject.id,
                )
                > sqlalchemy.tuple_(
                    collection_id,
                    next_kwargs["date_added"],
                    next_kwargs["id"],
                )
            )
        return query

    def _apply_match_id(
        self, query: Query, match_id: Optional[List[str]] = None
    ) -> Query:
        if match_id is not None:
            query = query.filter(taxii2models.STIXObject.id.in_(match_id))
        return query

    def _apply_match_type(
        self, query: Query, match_type: Optional[List[str]] = None
    ) -> Query:
        if match_type is not None:
            query = query.filter(taxii2models.STIXObject.type.in_(match_type))
        return query

    def _apply_match_version(
        self,
        query: Query,
        collection_id: uuid.UUID,
        match_version: Optional[List[str]] = None,
    ) -> Query:
        if match_version is None:
            match_version = ["last"]
        if "all" in match_version:
            return query
        version_filters = []

        for value in match_version:
            if value == "first":
                VersionSTIXObject = aliased(taxii2models.STIXObject, name="oso_min")

                min_versions_subq = (
                    sqlalchemy.select(
                        VersionSTIXObject.version,
                    )
                    .where(  # type: ignore[call-arg]
                        VersionSTIXObject.collection_id == collection_id,
                        VersionSTIXObject.id == taxii2models.STIXObject.id,
                        VersionSTIXObject.version.isnot(None),
                    )
                    .order_by(VersionSTIXObject.version.asc())
                    .limit(1)
                    .scalar_subquery()  # type: ignore[attr-defined]
                    .correlate(taxii2models.STIXObject)
                )
                version_filters.append(
                    min_versions_subq == taxii2models.STIXObject.version
                )
            elif value == "last":
                VersionSTIXObject = aliased(taxii2models.STIXObject, name="oso_max")

                max_versions_subq = (
                    sqlalchemy.select(
                        VersionSTIXObject.version,
                    )
                    .where(  # type: ignore[call-arg]
                        VersionSTIXObject.collection_id == collection_id,
                        VersionSTIXObject.id == taxii2models.STIXObject.id,
                        VersionSTIXObject.version.isnot(None),
                    )
                    .order_by(VersionSTIXObject.version.desc())
                    .limit(1)
                    .scalar_subquery()  # type: ignore[attr-defined]
                    .correlate(taxii2models.STIXObject)
                )
                version_filters.append(
                    max_versions_subq == taxii2models.STIXObject.version
                )
            else:
                version_filters.append(taxii2models.STIXObject.version == value)
        query = query.filter(reduce(or_, version_filters))
        return query

    def _apply_match_spec_version(
        self, query: Query, match_spec_version: Optional[List[str]] = None
    ) -> Query:
        if match_spec_version is not None:
            query = query.filter(
                taxii2models.STIXObject.spec_version.in_(match_spec_version)
            )
        return query

    def _apply_limit(
        self,
        query: Query,
        limit: Optional[int] = None,
        include_lookahead: bool = True,
    ) -> Tuple[Query, bool]:
        if limit is not None:
            query = query.limit(limit + (1 if include_lookahead else 0))
        return query, False

    @staticmethod
    def _materialize_page(query: Query, limit: Optional[int]) -> Tuple[List, bool]:
        """Fetch one look-ahead row instead of issuing a separate count query."""
        items = query.all()
        more = limit is not None and len(items) > limit
        if more:
            items = items[:limit]
        return items, more

    @staticmethod
    def _take_byte_bounded_page(
        iterator: Iterator,
        limit: Optional[int],
        max_page_bytes: int,
        item_size,
    ) -> Tuple[List, bool, int, Optional[str], bool]:
        """Consume one page, retaining a single item which exceeds the budget."""

        items = []
        encoded_bytes = 0
        stop_reason = None
        oversized_object = False
        more = False
        for item in iterator:
            if limit is not None and len(items) >= limit:
                more = True
                stop_reason = "objects"
                break

            size = item_size(item)
            separator_size = 2 if items else 0
            if (
                max_page_bytes
                and items
                and encoded_bytes + separator_size + size > max_page_bytes
            ):
                more = True
                stop_reason = "bytes"
                break

            items.append(item)
            encoded_bytes += separator_size + size
            if max_page_bytes and size > max_page_bytes:
                oversized_object = True

        return items, more, encoded_bytes, stop_reason, oversized_object

    @staticmethod
    def _object_response_data(obj) -> Dict:
        return {
            "id": obj.id,
            "type": obj.type,
            "spec_version": obj.spec_version,
            **(obj.serialized_data or {}),
        }

    @classmethod
    def _encoded_object_size(cls, obj) -> int:
        encoded = json.dumps(cls._object_response_data(obj), cls=UuidJsonEncoder)
        return len(encoded.encode("utf-8"))

    @staticmethod
    def _close_iterator(iterator) -> None:
        close = getattr(iterator, "close", None)
        if close is not None:
            close()

    @staticmethod
    def _stream_date_added_bounds(
        query: Query,
    ) -> Tuple[Optional[datetime.datetime], Optional[datetime.datetime]]:
        """Find stream header bounds with indexable endpoint probes."""

        date_added = taxii2models.STIXObject.date_added
        object_id = taxii2models.STIXObject.id
        query = query.filter(date_added.isnot(None))
        first_row = (
            query.with_entities(date_added)
            .order_by(None)
            .order_by(date_added.asc(), object_id.asc())
            .first()
        )
        if first_row is None:
            return None, None
        last_row = (
            query.with_entities(date_added)
            .order_by(None)
            .order_by(date_added.desc(), object_id.desc())
            .first()
        )
        assert last_row is not None
        return first_row[0], last_row[0]

    def _filtered_objects_query(
        self,
        collection_id: uuid.UUID,
        limit: Optional[int] = None,
        added_after: Optional[datetime.datetime] = None,
        next_kwargs: Optional[Dict] = None,
        match_id: Optional[List[str]] = None,
        match_type: Optional[List[str]] = None,
        match_version: Optional[List[str]] = None,
        match_spec_version: Optional[List[str]] = None,
        ordered: bool = True,
        session: Optional[Session] = None,
        include_lookahead: bool = True,
    ) -> Tuple[Query, bool]:
        query = self._objects_query(collection_id, ordered, session=session)
        query = self._apply_added_after(query, added_after)
        query = self._apply_next_kwargs(query, collection_id, next_kwargs)
        query = self._apply_match_id(query, match_id)
        query = self._apply_match_type(query, match_type)
        query = self._apply_match_version(query, collection_id, match_version)
        query = self._apply_match_spec_version(query, match_spec_version)
        query, more = self._apply_limit(
            query,
            limit,
            include_lookahead=include_lookahead,
        )
        return query, more

    def get_manifest(
        self,
        collection_id: uuid.UUID,
        limit: Optional[int] = None,
        added_after: Optional[datetime.datetime] = None,
        next_kwargs: Optional[Dict] = None,
        match_id: Optional[List[str]] = None,
        match_type: Optional[List[str]] = None,
        match_version: Optional[List[str]] = None,
        match_spec_version: Optional[List[str]] = None,
    ) -> Tuple[List[entities.ManifestRecord], bool]:
        if self.db.engine.dialect.name == "postgresql":
            self._configure_postgresql_object_read(self.db.session)
        query, more = self._filtered_objects_query(
            collection_id=collection_id,
            limit=limit,
            added_after=added_after,
            next_kwargs=next_kwargs,
            match_id=match_id,
            match_type=match_type,
            match_version=match_version,
            match_spec_version=match_spec_version,
        )
        query = query.options(
            load_only(
                taxii2models.STIXObject.id,
                taxii2models.STIXObject.date_added,
                taxii2models.STIXObject.version,
                taxii2models.STIXObject.spec_version,
            )
        )
        items, more = self._materialize_page(query, limit)
        return (
            [
                entities.ManifestRecord(
                    id=obj.id,
                    date_added=obj.date_added,
                    version=obj.version,
                    spec_version=obj.spec_version,
                )
                for obj in items
            ],
            more,
        )

    def get_objects(
        self,
        collection_id: uuid.UUID,
        limit: Optional[int] = None,
        added_after: Optional[datetime.datetime] = None,
        next_kwargs: Optional[Dict] = None,
        match_id: Optional[List[str]] = None,
        match_type: Optional[List[str]] = None,
        match_version: Optional[List[str]] = None,
        match_spec_version: Optional[List[str]] = None,
    ) -> Tuple[List[entities.STIXObject], bool, Optional[str]]:
        if self.db.engine.dialect.name == "postgresql":
            self._configure_postgresql_object_read(self.db.session)
        query, more = self._filtered_objects_query(
            collection_id=collection_id,
            limit=limit,
            added_after=added_after,
            next_kwargs=next_kwargs,
            match_id=match_id,
            match_type=match_type,
            match_version=match_version,
            match_spec_version=match_spec_version,
        )
        query = query.execution_options(
            stream_results=True,
            max_row_buffer=self.page_objects_batch_size,
        ).yield_per(self.page_objects_batch_size)
        iterator = iter(query)
        page_byte_budget = self.max_page_bytes if limit is not None else 0
        try:
            items, more, encoded_bytes, stop_reason, oversized = (
                self._take_byte_bounded_page(
                    iterator,
                    limit,
                    page_byte_budget,
                    self._encoded_object_size,
                )
            )
        finally:
            self._close_iterator(iterator)
        if more:
            next_param = self.get_next_param(
                {"id": items[-1].id, "date_added": items[-1].date_added}
            )
        else:
            next_param = None
        log.info(
            "taxii2.objects.page_materialized",
            objects=len(items),
            requested_limit=limit,
            encoded_object_bytes=encoded_bytes,
            max_page_bytes=page_byte_budget,
            stop_reason=stop_reason,
            oversized_object=oversized,
        )
        return (
            [
                entities.STIXObject(
                    id=obj.id,
                    collection_id=collection_id,
                    type=obj.type,
                    spec_version=obj.spec_version,
                    date_added=obj.date_added,
                    version=obj.version,
                    serialized_data=obj.serialized_data,
                )
                for obj in items
            ],
            more,
            next_param,
        )

    def get_objects_stream(
        self,
        collection_id: uuid.UUID,
        limit: Optional[int] = None,
        added_after: Optional[datetime.datetime] = None,
        next_kwargs: Optional[Dict] = None,
        match_id: Optional[List[str]] = None,
        match_type: Optional[List[str]] = None,
        match_version: Optional[List[str]] = None,
        match_spec_version: Optional[List[str]] = None,
    ) -> Optional[STIXObjectStream]:
        """Build or stream a PostgreSQL result from one repeatable snapshot."""

        if self.db.engine.dialect.name != "postgresql":
            return None

        # The manager resolves the collection and permissions through the
        # request-scoped session before calling this method. End that short
        # transaction before opening the dedicated repeatable-read object
        # transaction below; otherwise it can remain idle at the database
        # default timeout while a large page is assembled.
        self.db.session.remove()

        # A byte budget refines an explicitly paged request; it must not turn
        # an unbounded dump into a page merely because max_page_bytes is
        # configured. Requests without ``limit`` retain the server-side cursor
        # streaming path below.
        if limit is not None:
            return self._get_serialized_object_page(
                collection_id=collection_id,
                limit=limit,
                added_after=added_after,
                next_kwargs=next_kwargs,
                match_id=match_id,
                match_type=match_type,
                match_version=match_version,
                match_spec_version=match_spec_version,
            )

        connection = self.db.engine.connect().execution_options(
            isolation_level="REPEATABLE READ"
        )
        session = Session(bind=connection)
        closed = False
        row_iterator: Optional[Iterator] = None

        def _close():
            nonlocal closed, row_iterator
            if closed:
                return
            closed = True
            if row_iterator is not None:
                try:
                    # A PostgreSQL named cursor must be closed before its
                    # transaction. Otherwise rollback invalidates it and the
                    # pool emits "named cursor isn't valid anymore" while
                    # performing its own delayed cleanup.
                    close_iterator = getattr(row_iterator, "close", None)
                    if close_iterator is not None:
                        close_iterator()
                except Exception:
                    log.exception(
                        "taxii2.objects.stream_cursor_close_failed",
                        collection_id=str(collection_id),
                    )
                finally:
                    row_iterator = None
            try:
                session.close()
            except Exception:
                # Cleanup must not turn a successfully exhausted row stream
                # into a truncated HTTP response.
                log.exception(
                    "taxii2.objects.stream_session_close_failed",
                    collection_id=str(collection_id),
                )
            try:
                connection.close()
            except Exception:
                log.exception(
                    "taxii2.objects.stream_connection_close_failed",
                    collection_id=str(collection_id),
                )

        filter_kwargs = {
            "collection_id": collection_id,
            "added_after": added_after,
            "next_kwargs": next_kwargs,
            "match_id": match_id,
            "match_type": match_type,
            "match_version": match_version,
            "match_spec_version": match_spec_version,
            "session": session,
        }
        try:
            # Establish one read-only repeatable snapshot before calculating
            # headers. The row cursor below remains in this same transaction.
            session.execute(sqlalchemy.text("SET TRANSACTION READ ONLY"))
            self._configure_postgresql_object_read(session)
            bounds_query, _ = self._filtered_objects_query(
                ordered=False, **filter_kwargs
            )
            date_added_first, date_added_last = self._stream_date_added_bounds(
                bounds_query
            )
            if date_added_first is None:
                _close()
                return STIXObjectStream(
                    iter(()), None, None, _close, has_objects=False
                )

            rows, _ = self._filtered_objects_query(ordered=True, **filter_kwargs)
            rows = rows.with_entities(
                taxii2models.STIXObject.id,
                taxii2models.STIXObject.type,
                taxii2models.STIXObject.spec_version,
                sqlalchemy.cast(
                    taxii2models.STIXObject.serialized_data, sqlalchemy.Text
                ),
            )
            rows = rows.execution_options(
                stream_results=True,
                max_row_buffer=self.stream_objects_batch_size,
            ).yield_per(self.stream_objects_batch_size)
            row_iterator = iter(rows)
        except Exception:
            _close()
            raise

        def _objects():
            completed = False
            try:
                iterator = row_iterator
                assert iterator is not None
                for (
                    object_id,
                    object_type,
                    spec_version,
                    serialized_data,
                ) in iterator:
                    yield self._serialized_object_text(
                        object_id,
                        object_type,
                        spec_version,
                        serialized_data,
                    )
                completed = True
            finally:
                # On normal exhaustion the HTTP response owns cleanup through
                # call_on_close(). This lets the envelope emit its closing
                # JSON tokens before database cleanup begins. Still clean up
                # immediately on cursor errors or abandoned iteration.
                if not completed:
                    _close()

        return STIXObjectStream(
            objects=_objects(),
            date_added_first=date_added_first,
            date_added_last=date_added_last,
            close=_close,
            objects_are_serialized=True,
            has_objects=True,
        )

    @staticmethod
    def _serialized_object_text(
        object_id: str,
        object_type: str,
        spec_version: str,
        serialized_data: Optional[str],
    ) -> str:
        """Combine identity fields with stored JSON without a JSONB round trip."""

        identity = json.dumps(
            {
                "id": object_id,
                "type": object_type,
                "spec_version": spec_version,
            },
            cls=UuidJsonEncoder,
        )
        properties = (serialized_data or "{}").strip()
        if not properties.startswith("{") or not properties.endswith("}"):
            raise ValueError("stored STIX serialized_data must be a JSON object")
        property_body = properties[1:-1].strip()
        if not property_body:
            return identity
        return identity[:-1] + ", " + property_body + "}"

    def _get_serialized_object_page(
        self,
        collection_id: uuid.UUID,
        limit: Optional[int] = None,
        added_after: Optional[datetime.datetime] = None,
        next_kwargs: Optional[Dict] = None,
        match_id: Optional[List[str]] = None,
        match_type: Optional[List[str]] = None,
        match_version: Optional[List[str]] = None,
        match_spec_version: Optional[List[str]] = None,
    ) -> STIXObjectStream:
        """Stream one encoded page while discovering its byte boundary."""

        connection = self.db.engine.connect().execution_options(
            isolation_level="REPEATABLE READ"
        )
        session = Session(bind=connection)
        closed = False

        def _close():
            nonlocal closed
            if closed:
                return
            closed = True
            try:
                session.close()
            except Exception:
                log.exception(
                    "taxii2.objects.page_session_close_failed",
                    collection_id=str(collection_id),
                )
                try:
                    connection.invalidate()
                except Exception:
                    log.exception(
                        "taxii2.objects.page_connection_invalidate_failed",
                        collection_id=str(collection_id),
                    )
            try:
                connection.close()
            except Exception:
                log.exception(
                    "taxii2.objects.page_connection_close_failed",
                    collection_id=str(collection_id),
                )

        try:
            session.execute(sqlalchemy.text("SET TRANSACTION READ ONLY"))
            self._configure_postgresql_object_read(session)
        except Exception:
            _close()
            raise

        stream: Optional[STIXObjectStream] = None

        def _objects():
            page_started_at = time.monotonic()
            objects_yielded = 0
            encoded_bytes = 0
            stop_reason = None
            oversized = False
            more = False
            first = None
            last = None
            first_object_elapsed_seconds = None
            database_batches = 0
            slowest_database_batch_seconds = 0.0
            current_next_kwargs = next_kwargs
            adaptive_fetch_count = 1
            try:
                while True:
                    remaining = (
                        limit - objects_yielded if limit is not None else None
                    )
                    if remaining is not None and remaining <= 0:
                        break
                    fetch_count = min(
                        adaptive_fetch_count,
                        self.page_objects_batch_size,
                    )
                    if remaining is not None:
                        fetch_count = min(fetch_count, remaining)

                    # A small SQL LIMIT changes PostgreSQL's planning target,
                    # preventing a 500-object page from becoming one blocking
                    # operation. The strict keyset cursor advances each batch
                    # within this same repeatable-read snapshot.
                    batch_started_at = time.monotonic()
                    query, _ = self._filtered_objects_query(
                        collection_id=collection_id,
                        limit=fetch_count,
                        added_after=added_after,
                        next_kwargs=current_next_kwargs,
                        match_id=match_id,
                        match_type=match_type,
                        match_version=match_version,
                        match_spec_version=match_spec_version,
                        ordered=True,
                        session=session,
                        # Internal keyset batches must use the exact limit.
                        # The ordinary page helper adds one look-ahead row,
                        # which turns the initial LIMIT 1 probe into LIMIT 2
                        # and can select a dramatically slower PostgreSQL
                        # plan before the first response object is available.
                        include_lookahead=False,
                    )
                    rows = query.with_entities(
                        taxii2models.STIXObject.date_added,
                        taxii2models.STIXObject.id,
                        taxii2models.STIXObject.type,
                        taxii2models.STIXObject.spec_version,
                        sqlalchemy.cast(
                            taxii2models.STIXObject.serialized_data,
                            sqlalchemy.Text,
                        )
                    ).all()
                    database_batches += 1
                    batch_elapsed = time.monotonic() - batch_started_at
                    slowest_database_batch_seconds = max(
                        slowest_database_batch_seconds,
                        batch_elapsed,
                    )
                    if database_batches == 1:
                        log.info(
                            "taxii2.objects.page_first_batch",
                            collection_id=str(collection_id),
                            rows=min(len(rows), fetch_count),
                            requested_rows=fetch_count,
                            elapsed_seconds=round(batch_elapsed, 3),
                        )
                    if batch_elapsed >= 1.0:
                        log.warning(
                            "taxii2.objects.page_slow_batch",
                            collection_id=str(collection_id),
                            batch=database_batches,
                            requested_rows=fetch_count,
                            rows=len(rows),
                            elapsed_seconds=round(batch_elapsed, 3),
                            cursor_date_added=(
                                current_next_kwargs.get("date_added")
                                if current_next_kwargs
                                else None
                            ),
                            cursor_id=(
                                current_next_kwargs.get("id")
                                if current_next_kwargs
                                else None
                            ),
                        )

                    # A full exact-limit batch may have another row. Continue
                    # with the next keyset query while the page has capacity.
                    # At the client's object limit this conservatively emits
                    # more=true; the following page proves exhaustion without
                    # delaying this response on a potentially slow look-ahead.
                    batch_has_more = len(rows) == fetch_count
                    batch = rows
                    if not batch:
                        break

                    stopped_for_bytes = False
                    for row in batch:
                        serialized = self._serialized_object_text(
                            row[1], row[2], row[3], row[4]
                        )
                        size = len(serialized.encode("utf-8"))
                        separator_size = 2 if objects_yielded else 0
                        if (
                            self.max_page_bytes
                            and objects_yielded
                            and encoded_bytes + separator_size + size
                            > self.max_page_bytes
                        ):
                            more = True
                            stop_reason = "bytes"
                            stopped_for_bytes = True
                            break

                        if first is None:
                            first = row
                            first_object_elapsed_seconds = round(
                                time.monotonic() - page_started_at, 3
                            )
                        last = row
                        objects_yielded += 1
                        encoded_bytes += separator_size + size
                        if self.max_page_bytes and size > self.max_page_bytes:
                            oversized = True
                        yield serialized

                    if stopped_for_bytes:
                        break
                    if limit is not None and objects_yielded >= limit:
                        more = batch_has_more
                        if more:
                            stop_reason = "objects"
                        break
                    if not batch_has_more:
                        break

                    batch_last = batch[-1]
                    current_next_kwargs = {
                        "date_added": batch_last[0],
                        "id": batch_last[1],
                    }
                    adaptive_fetch_count = min(
                        self.page_objects_batch_size,
                        adaptive_fetch_count * 2,
                    )

                assert stream is not None
                stream.has_objects = objects_yielded > 0
                stream.more = more
                stream.date_added_first = first[0] if first is not None else None
                stream.date_added_last = last[0] if last is not None else None
                if more and last is not None:
                    stream.next_param = self.get_next_param(
                        {"date_added": last[0], "id": last[1]}
                    )
                log.info(
                    "taxii2.objects.page_streamed",
                    collection_id=str(collection_id),
                    objects=objects_yielded,
                    requested_limit=limit,
                    encoded_object_bytes=encoded_bytes,
                    max_page_bytes=self.max_page_bytes,
                    stop_reason=stop_reason,
                    oversized_object=oversized,
                    first_object_elapsed_seconds=first_object_elapsed_seconds,
                    database_batches=database_batches,
                    slowest_database_batch_seconds=round(
                        slowest_database_batch_seconds, 3
                    ),
                )
            except GeneratorExit:
                log.warning(
                    "taxii2.objects.page_aborted",
                    collection_id=str(collection_id),
                    objects=objects_yielded,
                    requested_limit=limit,
                    encoded_object_bytes=encoded_bytes,
                    database_batches=database_batches,
                    first_object_elapsed_seconds=first_object_elapsed_seconds,
                    slowest_database_batch_seconds=round(
                        slowest_database_batch_seconds, 3
                    ),
                )
                raise
            finally:
                _close()

        objects = _objects()

        def _close_stream():
            try:
                objects.close()
            finally:
                _close()

        stream = STIXObjectStream(
            objects=objects,
            date_added_first=None,
            date_added_last=None,
            close=_close_stream,
            objects_are_serialized=True,
            has_objects=None,
        )
        return stream

    def _configure_postgresql_object_read(self, session: Session) -> None:
        """Apply transaction-local PostgreSQL settings for object reads."""

        if self.postgresql_disable_incremental_sort:
            # PostgreSQL 13+ exposes incremental sort. Apply the setting only
            # when the server supports it so older releases remain compatible.
            # The bad plan this prevents scanned more than 11 million
            # historical rows before returning a 500-object page despite the
            # fully ordered collection pagination index being available.
            session.execute(
                sqlalchemy.text(
                    "SELECT set_config("
                    "'enable_incremental_sort', 'off', true) "
                    "WHERE EXISTS ("
                    "SELECT 1 FROM pg_settings "
                    "WHERE name = 'enable_incremental_sort'"
                    ")"
                )
            )
        self._ensure_postgresql_stream_idle_timeout(session)

    def _ensure_postgresql_stream_idle_timeout(self, session: Session) -> None:
        """Enforce the configured minimum timeout for an object-read transaction."""

        timeout_seconds = self.stream_idle_transaction_timeout_seconds
        if timeout_seconds == 0:
            return
        setting = session.execute(
            sqlalchemy.text(
                "SELECT setting FROM pg_settings "
                "WHERE name = 'idle_in_transaction_session_timeout'"
            )
        ).scalar_one_or_none()
        if setting is None:
            # PostgreSQL versions before 9.6 do not expose this setting.
            log.warning("taxii2.stream_idle_transaction_timeout.unsupported")
            return
        effective_timeout_milliseconds = int(setting)
        effective_timeout_seconds = effective_timeout_milliseconds / 1000
        if effective_timeout_seconds >= timeout_seconds:
            return
        session.execute(
            sqlalchemy.text(
                "SELECT set_config("
                "'idle_in_transaction_session_timeout', :timeout, true)"
            ),
            {"timeout": f"{timeout_seconds}s"},
        )
        if effective_timeout_seconds:
            log.warning(
                "taxii2.stream_idle_transaction_timeout.raised_to_minimum",
                effective_seconds=effective_timeout_seconds,
                configured_minimum_seconds=timeout_seconds,
            )
        else:
            log.info(
                "taxii2.stream_idle_transaction_timeout.applied",
                seconds=timeout_seconds,
            )

    def _database_now(self):
        """Return database time normalized to an aware UTC datetime."""

        value = self.db.session.execute(sqlalchemy.select(func.now())).scalar_one()
        if value.tzinfo is None:
            value = value.replace(tzinfo=datetime.timezone.utc)
        return value.astimezone(datetime.timezone.utc)

    def _enqueue_mutation(
        self,
        api_root_id: uuid.UUID,
        collection_id: uuid.UUID,
        operation: str,
        record_count: int,
        payload_data: Optional[Dict],
        payload_bytes: Optional[bytes] = None,
        logical_payload_size: Optional[int] = None,
    ) -> entities.Job:
        """Atomically admit one durable mutation and return its TAXII status."""

        payload = payload_bytes
        if payload is None:
            if payload_data is None:
                raise ValueError("an async queue payload is required")
            payload = json.dumps(
                payload_data, separators=(",", ":"), ensure_ascii=False
            ).encode("utf-8")
        payload_size = max(len(payload), logical_payload_size or 0)
        job_id = uuid.uuid4()
        task_id = uuid.uuid4()

        def _admit():
            now = self._database_now()
            capacity = (
                self.db.session.query(taxii2models.AsyncQueueCapacity)
                .filter(taxii2models.AsyncQueueCapacity.id == 1)
                .with_for_update()
                .one()
            )
            # The real collection row is a portable serialization point for
            # lazily creating its FIFO counter row.
            (
                self.db.session.query(taxii2models.Collection.id)
                .filter(taxii2models.Collection.id == collection_id)
                .with_for_update()
                .one()
            )
            queue_collection = self.db.session.query(
                taxii2models.AsyncQueueCollection
            ).get(collection_id)
            if queue_collection is None:
                queue_collection = taxii2models.AsyncQueueCollection(
                    collection_id=collection_id,
                    next_sequence=0,
                    outstanding_tasks=0,
                )
                self.db.session.add(queue_collection)
                self.db.session.flush()
            if queue_collection.outstanding_tasks >= self.async_queue["depth"]:
                log.warning(
                    "taxii2.async_queue.admission_rejected",
                    scope="collection",
                    collection_id=str(collection_id),
                )
                raise AsyncQueueFull(
                    "collection", self.async_queue["retry_after_seconds"]
                )
            if (
                capacity.queued_bytes + payload_size
                > self.async_queue["max_queued_bytes"]
            ):
                log.warning(
                    "taxii2.async_queue.admission_rejected",
                    scope="global",
                    collection_id=str(collection_id),
                )
                raise AsyncQueueFull(
                    "global", self.async_queue["retry_after_seconds"]
                )

            sequence = queue_collection.next_sequence
            queue_collection.next_sequence += 1
            queue_collection.outstanding_tasks += 1
            capacity.queued_bytes += payload_size
            self.db.session.add(
                taxii2models.Job(
                    id=job_id,
                    api_root_id=api_root_id,
                    status="pending",
                    request_timestamp=now,
                    total_count=record_count,
                    success_count=0,
                    failure_count=0,
                    pending_count=record_count,
                )
            )
            # These models intentionally have no ORM relationships. Flush each
            # parent before adding its child so every backend observes the FK
            # order Job -> Task -> Payload. Flushes remain part of this single
            # admission transaction and do not weaken atomicity.
            self.db.session.flush()
            self.db.session.add(
                taxii2models.AsyncQueueTask(
                    id=task_id,
                    job_id=job_id,
                    collection_id=collection_id,
                    sequence=sequence,
                    operation=operation,
                    state="queued",
                    payload_size=payload_size,
                    record_count=record_count,
                    checkpoint=0,
                    affected_count=0,
                    attempt_count=0,
                    queued_at=now,
                    available_at=now,
                )
            )
            self.db.session.flush()
            self.db.session.add(
                taxii2models.AsyncQueuePayload(task_id=task_id, payload=payload)
            )
            if self.db.engine.dialect.name == "postgresql":
                self.db.session.execute(
                    sqlalchemy.text(
                        "SELECT pg_notify('opentaxii_async_queue', :collection_id)"
                    ),
                    {"collection_id": str(collection_id)},
                )
            return now

        request_timestamp = self._run_with_retry(_admit)
        log.info(
            "taxii2.async_queue.admitted",
            task_id=str(task_id),
            job_id=str(job_id),
            collection_id=str(collection_id),
            operation=operation,
            records=record_count,
            payload_bytes=payload_size,
        )
        return entities.Job(
            id=job_id,
            api_root_id=api_root_id,
            status="pending",
            request_timestamp=request_timestamp,
            total_count=record_count,
            success_count=0,
            failure_count=0,
            pending_count=record_count,
        )

    def add_objects(
        self,
        api_root_id: uuid.UUID,
        collection_id: uuid.UUID,
        objects: Optional[List[Dict]],
        payload_bytes: Optional[bytes] = None,
    ) -> entities.Job:
        if self.async_queue["enabled"]:
            return self._enqueue_mutation(
                api_root_id,
                collection_id,
                "upsert",
                len(objects) if objects is not None else 0,
                {"objects": objects} if objects is not None else None,
                payload_bytes=payload_bytes,
            )
        if objects is None:
            raise ValueError("objects are required for synchronous writes")
        request_timestamp = datetime.datetime.now(datetime.timezone.utc)
        job_id = uuid.uuid4()
        job_row = {
            "id": job_id,
            "api_root_id": api_root_id,
            "status": "pending",
            "request_timestamp": request_timestamp,
            "completed_timestamp": None,
            "total_count": 0,
            "success_count": 0,
            "failure_count": 0,
            "pending_count": 0,
        }
        job_details = []
        job_detail_rows = []
        stix_rows = []
        stix_exclude_keys = ("id", "type", "spec_version")
        for obj in objects:
            version = get_object_version(obj)
            stix_rows.append(
                {
                    "id": obj["id"],
                    "collection_id": collection_id,
                    "type": obj["id"].split("--")[0],
                    "spec_version": obj["spec_version"],
                    "date_added": request_timestamp,
                    "version": version,
                    "serialized_data": {
                        key: value
                        for (key, value) in obj.items()
                        if key not in stix_exclude_keys
                    },
                }
            )
            job_detail_row = {
                "id": uuid.uuid4(),
                "job_id": job_id,
                "stix_id": obj["id"],
                "version": version,
                "message": "",
                "status": "success",
            }
            job_detail_rows.append(job_detail_row)
            job_details.append(taxii2models.JobDetail(**job_detail_row))

        def _create_job():
            self.db.session.execute(taxii2models.Job.__table__.insert(), [job_row])

        self._run_with_retry(_create_job)

        stix_rows.sort(key=lambda row: (row["id"], row["version"]))
        deleted_versions = 0
        for start in range(0, len(stix_rows), self.upsert_batch_size):
            batch = stix_rows[start : start + self.upsert_batch_size]

            def _write_stix_batch(batch=batch):
                self._lock_objects(collection_id, [row["id"] for row in batch])
                self._insert_stix_rows(batch)
                if self.only_keep_latest_version:
                    return self._prune_old_versions(
                        collection_id, [row["id"] for row in batch]
                    )
                return 0

            deleted_versions += self._run_with_retry(_write_stix_batch)

        if self.only_keep_latest_version and stix_rows:
            log.info(
                "taxii2.add_objects.prune_latest_only",
                api_root_id=str(api_root_id),
                collection_id=str(collection_id),
                object_count=len({row["id"] for row in stix_rows}),
                deleted_versions=deleted_versions,
            )

        for start in range(0, len(job_detail_rows), self.upsert_batch_size):
            batch = job_detail_rows[start : start + self.upsert_batch_size]

            def _write_job_detail_batch(batch=batch):
                self.db.session.execute(
                    taxii2models.JobDetail.__table__.insert(), batch
                )

            self._run_with_retry(_write_job_detail_batch)

        total_count = len(objects)
        success_count = total_count
        completed_timestamp = datetime.datetime.now(datetime.timezone.utc)

        def _complete_job():
            self.db.session.query(taxii2models.Job).filter(
                taxii2models.Job.id == job_id
            ).update(
                {
                    taxii2models.Job.status: "complete",
                    taxii2models.Job.completed_timestamp: completed_timestamp,
                    taxii2models.Job.total_count: total_count,
                    taxii2models.Job.success_count: success_count,
                    taxii2models.Job.failure_count: 0,
                    taxii2models.Job.pending_count: 0,
                },
                synchronize_session=False,
            )

        self._run_with_retry(_complete_job)

        job = taxii2models.Job(
            id=job_id,
            api_root_id=api_root_id,
            status="complete",
            request_timestamp=request_timestamp,
            completed_timestamp=completed_timestamp,
            total_count=total_count,
            success_count=success_count,
            failure_count=0,
            pending_count=0,
        )
        return self._job_and_details_to_entity(job, job_details)

    def get_object(
        self,
        collection_id: uuid.UUID,
        object_id: str,
        limit: Optional[int] = None,
        added_after: Optional[datetime.datetime] = None,
        next_kwargs: Optional[Dict] = None,
        match_version: Optional[List[str]] = None,
        match_spec_version: Optional[List[str]] = None,
    ) -> Tuple[Optional[List[entities.STIXObject]], bool, Optional[str]]:
        """
        Get single object from database.

        Should return `None` when object matching object_id doesn't exist.
        """
        if (
            not self.db.session.query(literal(True))
            .filter(
                self.db.session.query(taxii2models.STIXObject)
                .filter(
                    taxii2models.STIXObject.id == object_id,
                    taxii2models.STIXObject.collection_id == collection_id,
                )
                .exists()
            )
            .scalar()
        ):
            return (None, False, None)
        query, more = self._filtered_objects_query(
            collection_id=collection_id,
            limit=limit,
            added_after=added_after,
            next_kwargs=next_kwargs,
            match_id=[object_id],
            match_version=match_version,
            match_spec_version=match_spec_version,
        )
        items, more = self._materialize_page(query, limit)
        if more:
            next_param = self.get_next_param(
                {"id": items[-1].id, "date_added": items[-1].date_added}
            )
        else:
            next_param = None
        return (
            [
                entities.STIXObject(
                    id=obj.id,
                    collection_id=collection_id,
                    type=obj.type,
                    spec_version=obj.spec_version,
                    date_added=obj.date_added,
                    version=obj.version,
                    serialized_data=obj.serialized_data,
                )
                for obj in items
            ],
            more,
            next_param,
        )

    def delete_object(
        self,
        collection_id: uuid.UUID,
        object_id: str,
        match_version: Optional[List[str]] = None,
        match_spec_version: Optional[List[str]] = None,
        logical_payload_size: Optional[int] = None,
    ):
        return self.delete_objects(
            collection_id=collection_id,
            object_ids=[object_id],
            match_version=match_version,
            match_spec_version=match_spec_version,
            logical_payload_size=logical_payload_size,
        )

    def delete_objects(
        self,
        collection_id: uuid.UUID,
        object_ids: List[str],
        match_version: Optional[List[str]] = None,
        match_spec_version: Optional[List[str]] = None,
        logical_payload_size: Optional[int] = None,
    ):
        if match_version is None:
            match_version = ["all"]
        unique_ids = sorted(set(object_ids))

        if self.async_queue["enabled"]:
            api_root_id = (
                self.db.session.query(taxii2models.Collection.api_root_id)
                .filter(taxii2models.Collection.id == collection_id)
                .scalar()
            )
            self.db.session.remove()
            return self._enqueue_mutation(
                api_root_id,
                collection_id,
                "delete",
                len(unique_ids),
                {
                    "object_ids": unique_ids,
                    "match_version": match_version,
                    "match_spec_version": match_spec_version,
                },
                logical_payload_size=logical_payload_size,
            )

        deleted = 0
        for start in range(0, len(unique_ids), self.delete_batch_size):
            batch = unique_ids[start : start + self.delete_batch_size]

            def _delete_batch(batch=batch):
                self._lock_objects(collection_id, batch)
                query, _ = self._filtered_objects_query(
                    collection_id=collection_id,
                    match_id=batch,
                    match_version=match_version,
                    match_spec_version=match_spec_version,
                    ordered=False,
                )
                return query.delete(synchronize_session=False)

            deleted += self._run_with_retry(_delete_batch)

        return deleted

    def claim_async_task(self, owner: Optional[str] = None):
        """Atomically claim the oldest eligible head task from any collection."""

        owner = owner or f"{socket.gethostname()}:{uuid.uuid4()}"

        def _claim():
            now = self._database_now()
            earlier = aliased(taxii2models.AsyncQueueTask)
            task = taxii2models.AsyncQueueTask
            earlier_pending = (
                self.db.session.query(earlier.id)
                .filter(
                    earlier.collection_id == task.collection_id,
                    earlier.sequence < task.sequence,
                    earlier.state.in_(("queued", "retry", "processing")),
                )
                .exists()
            )
            eligible = or_(
                and_(
                    task.state.in_(("queued", "retry")),
                    task.available_at <= now,
                ),
                and_(task.state == "processing", task.lease_until < now),
            )
            query = (
                self.db.session.query(task)
                .filter(eligible, ~earlier_pending)
                .order_by(task.queued_at, task.collection_id, task.sequence)
            )
            if self.db.engine.dialect.name == "postgresql":
                query = query.with_for_update(skip_locked=True)
            else:
                query = query.with_for_update()
            row = query.first()
            if row is None:
                return None

            token = uuid.uuid4()
            attempt_limit_reached = (
                row.attempt_count >= self.async_queue["max_attempts"]
            )
            row.state = "processing"
            row.lease_owner = owner
            row.lease_token = token
            row.lease_until = now + datetime.timedelta(
                seconds=self.async_queue["lease_seconds"]
            )
            # An expired lease needs to be claimed and fenced before it can be
            # failed safely. Do not count that terminal recovery claim as a
            # fourth processing attempt.
            if not attempt_limit_reached:
                row.attempt_count += 1
            if row.started_at is None:
                row.started_at = now
            payload = None
            if not attempt_limit_reached:
                payload = (
                    self.db.session.query(taxii2models.AsyncQueuePayload.payload)
                    .filter(taxii2models.AsyncQueuePayload.task_id == row.id)
                    .scalar()
                )
            job = self.db.session.query(taxii2models.Job).get(row.job_id)
            return {
                "id": row.id,
                "job_id": row.job_id,
                "collection_id": row.collection_id,
                "operation": row.operation,
                "checkpoint": row.checkpoint,
                "affected_count": row.affected_count,
                "record_count": row.record_count,
                "attempt_count": row.attempt_count,
                "attempt_limit_reached": attempt_limit_reached,
                "token": token,
                "payload": payload,
                "request_timestamp": job.request_timestamp,
            }

        claimed = self._run_with_retry(_claim)
        if claimed is not None:
            log.info(
                "taxii2.async_queue.claimed",
                task_id=str(claimed["id"]),
                collection_id=str(claimed["collection_id"]),
                operation=claimed["operation"],
                attempt=claimed["attempt_count"],
            )
        return claimed

    def _owned_task(self, task_id, token):
        row = (
            self.db.session.query(taxii2models.AsyncQueueTask)
            .filter(
                taxii2models.AsyncQueueTask.id == task_id,
                taxii2models.AsyncQueueTask.state == "processing",
                taxii2models.AsyncQueueTask.lease_token == token,
            )
            .with_for_update()
            .one_or_none()
        )
        if row is None:
            raise AsyncQueueLeaseLost(str(task_id))
        return row

    def renew_async_task(self, task_id, token):
        """Renew a task lease using database time and its fencing token."""

        def _renew():
            row = self._owned_task(task_id, token)
            row.lease_until = self._database_now() + datetime.timedelta(
                seconds=self.async_queue["lease_seconds"]
            )

        self._run_with_retry(_renew)

    def _set_async_record_count(self, claimed, record_count):
        """Publish the object count after a worker parses an opaque envelope."""

        def _set_count():
            task = self._owned_task(claimed["id"], claimed["token"])
            task.record_count = record_count
            self.db.session.query(taxii2models.Job).filter(
                taxii2models.Job.id == task.job_id
            ).update(
                {
                    taxii2models.Job.total_count: record_count,
                    taxii2models.Job.pending_count: max(
                        0, record_count - task.checkpoint
                    ),
                },
                synchronize_session=False,
            )

        self._run_with_retry(_set_count)
        claimed["record_count"] = record_count

    def _async_upsert_rows(self, collection_id, objects, request_timestamp):
        """Build rows for one database batch, not the complete envelope."""

        exclude = ("id", "type", "spec_version")
        return [
            {
                "id": obj["id"],
                "collection_id": collection_id,
                "type": obj["id"].split("--")[0],
                "spec_version": obj["spec_version"],
                "date_added": request_timestamp,
                "version": get_object_version(obj),
                "serialized_data": {
                    key: value for key, value in obj.items() if key not in exclude
                },
            }
            for obj in objects
        ]

    def _process_async_upsert(self, claimed, data):
        objects = data["objects"]
        # Checkpoints must address a deterministic order after a retry. Sorting
        # the parsed list in place avoids a second envelope-sized row list.
        objects.sort(key=lambda obj: (obj["id"], get_object_version(obj)))
        for start in range(
            claimed["checkpoint"], len(objects), self.upsert_batch_size
        ):
            batch = self._async_upsert_rows(
                claimed["collection_id"],
                objects[start : start + self.upsert_batch_size],
                claimed["request_timestamp"],
            )
            end = start + len(batch)

            def _write_batch():
                task = self._owned_task(claimed["id"], claimed["token"])
                self._lock_objects(
                    claimed["collection_id"], [row["id"] for row in batch]
                )
                self._insert_stix_rows(batch)
                affected = len(batch)
                if self.only_keep_latest_version:
                    self._prune_old_versions(
                        claimed["collection_id"], [row["id"] for row in batch]
                    )
                now = self._database_now()
                task.checkpoint = end
                task.affected_count += affected
                task.lease_until = now + datetime.timedelta(
                    seconds=self.async_queue["lease_seconds"]
                )
                self.db.session.query(taxii2models.Job).filter(
                    taxii2models.Job.id == task.job_id
                ).update(
                    {
                        taxii2models.Job.success_count: end,
                        taxii2models.Job.pending_count: task.record_count - end,
                    },
                    synchronize_session=False,
                )

            self._run_with_retry(_write_batch)

    def _process_async_delete(self, claimed, data):
        object_ids = sorted(set(data["object_ids"]))
        match_version = data.get("match_version") or ["all"]
        match_spec_version = data.get("match_spec_version")
        for start in range(
            claimed["checkpoint"], len(object_ids), self.delete_batch_size
        ):
            batch = object_ids[start : start + self.delete_batch_size]
            end = start + len(batch)

            def _delete_batch():
                task = self._owned_task(claimed["id"], claimed["token"])
                self._lock_objects(claimed["collection_id"], batch)
                query, _ = self._filtered_objects_query(
                    collection_id=claimed["collection_id"],
                    match_id=batch,
                    match_version=match_version,
                    match_spec_version=match_spec_version,
                    ordered=False,
                )
                deleted = query.delete(synchronize_session=False)
                now = self._database_now()
                task.checkpoint = end
                task.affected_count += deleted
                task.lease_until = now + datetime.timedelta(
                    seconds=self.async_queue["lease_seconds"]
                )
                self.db.session.query(taxii2models.Job).filter(
                    taxii2models.Job.id == task.job_id
                ).update(
                    {
                        taxii2models.Job.success_count: end,
                        taxii2models.Job.pending_count: task.record_count - end,
                    },
                    synchronize_session=False,
                )

            self._run_with_retry(_delete_batch)

    def _lock_queue_terminal_rows(self, claimed):
        capacity = (
            self.db.session.query(taxii2models.AsyncQueueCapacity)
            .filter(taxii2models.AsyncQueueCapacity.id == 1)
            .with_for_update()
            .one()
        )
        queue_collection = (
            self.db.session.query(taxii2models.AsyncQueueCollection)
            .filter(
                taxii2models.AsyncQueueCollection.collection_id
                == claimed["collection_id"]
            )
            .with_for_update()
            .one()
        )
        task = self._owned_task(claimed["id"], claimed["token"])
        return capacity, queue_collection, task

    def _complete_async_task(self, claimed):
        def _complete():
            capacity, queue_collection, task = self._lock_queue_terminal_rows(
                claimed
            )
            now = self._database_now()
            task.state = "complete"
            task.completed_at = now
            task.lease_owner = None
            task.lease_token = None
            task.lease_until = None
            self.db.session.query(taxii2models.AsyncQueuePayload).filter(
                taxii2models.AsyncQueuePayload.task_id == task.id
            ).delete(synchronize_session=False)
            capacity.queued_bytes = max(0, capacity.queued_bytes - task.payload_size)
            queue_collection.outstanding_tasks = max(
                0, queue_collection.outstanding_tasks - 1
            )
            self.db.session.query(taxii2models.Job).filter(
                taxii2models.Job.id == task.job_id
            ).update(
                {
                    taxii2models.Job.status: "complete",
                    taxii2models.Job.completed_timestamp: now,
                    taxii2models.Job.success_count: task.record_count,
                    taxii2models.Job.failure_count: 0,
                    taxii2models.Job.pending_count: 0,
                },
                synchronize_session=False,
            )

        self._run_with_retry(_complete)
        log.info(
            "taxii2.async_queue.completed",
            task_id=str(claimed["id"]),
            collection_id=str(claimed["collection_id"]),
            operation=claimed["operation"],
            records=claimed["record_count"],
        )

    def _retry_async_task(self, claimed, error):
        if claimed["attempt_count"] >= self.async_queue["max_attempts"]:
            terminal_error = RuntimeError(
                "maximum async queue processing attempts "
                f"({self.async_queue['max_attempts']}) exhausted: {error}"
            )
            log.error(
                "taxii2.async_queue.retry_exhausted",
                task_id=str(claimed["id"]),
                attempt=claimed["attempt_count"],
                error=str(error),
            )
            self._fail_async_task(claimed, terminal_error)
            return

        def _retry():
            task = self._owned_task(claimed["id"], claimed["token"])
            now = self._database_now()
            delay = min(
                self.async_queue["max_retry_delay_seconds"],
                2 ** min(task.attempt_count, 8),
            )
            task.state = "retry"
            task.available_at = now + datetime.timedelta(seconds=delay)
            task.lease_owner = None
            task.lease_token = None
            task.lease_until = None
            task.last_error = str(error)[:8000]

        self._run_with_retry(_retry)
        log.warning(
            "taxii2.async_queue.retry_scheduled",
            task_id=str(claimed["id"]),
            attempt=claimed["attempt_count"],
            error=str(error),
        )

    def _trim_failure_payloads(self, capacity, required_bytes=0):
        limit = self.async_queue["max_failure_bytes"]
        while capacity.failed_bytes + required_bytes > limit:
            archived = (
                self.db.session.query(
                    taxii2models.AsyncQueueFailure.id,
                    taxii2models.AsyncQueueFailure.payload_size,
                )
                .filter(taxii2models.AsyncQueueFailure.payload.isnot(None))
                .order_by(taxii2models.AsyncQueueFailure.failed_at)
                .with_for_update()
                .first()
            )
            if archived is None:
                break
            capacity.failed_bytes = max(
                0, capacity.failed_bytes - archived.payload_size
            )
            self.db.session.query(taxii2models.AsyncQueueFailure).filter(
                taxii2models.AsyncQueueFailure.id == archived.id
            ).update(
                {
                    taxii2models.AsyncQueueFailure.payload: None,
                    taxii2models.AsyncQueueFailure.payload_size: 0,
                },
                synchronize_session=False,
            )

    def _fail_async_task(self, claimed, error):
        def _fail():
            capacity, queue_collection, task = self._lock_queue_terminal_rows(
                claimed
            )
            now = self._database_now()
            payload_row = self.db.session.query(
                taxii2models.AsyncQueuePayload
            ).get(task.id)
            payload = payload_row.payload if payload_row else None
            archive_size = len(payload) if payload else 0
            self._trim_failure_payloads(capacity, archive_size)
            if capacity.failed_bytes + archive_size > self.async_queue[
                "max_failure_bytes"
            ]:
                payload = None
                archive_size = 0
            self.db.session.add(
                taxii2models.AsyncQueueFailure(
                    id=task.id,
                    job_id=task.job_id,
                    collection_id=task.collection_id,
                    operation=task.operation,
                    payload=payload,
                    payload_size=archive_size,
                    record_count=task.record_count,
                    checkpoint=task.checkpoint,
                    affected_count=task.affected_count,
                    attempt_count=task.attempt_count,
                    queued_at=task.queued_at,
                    started_at=task.started_at,
                    failed_at=now,
                    error=str(error)[:8000],
                )
            )
            capacity.failed_bytes += archive_size
            capacity.queued_bytes = max(0, capacity.queued_bytes - task.payload_size)
            queue_collection.outstanding_tasks = max(
                0, queue_collection.outstanding_tasks - 1
            )
            if payload_row:
                self.db.session.delete(payload_row)
            task.state = "failed"
            task.completed_at = now
            task.last_error = str(error)[:8000]
            task.lease_owner = None
            task.lease_token = None
            task.lease_until = None
            # A syntactically invalid opaque envelope has no knowable object
            # count. Still publish one failure so a completed status cannot be
            # mistaken for a successful empty request.
            remaining = max(0, task.record_count - task.checkpoint)
            if task.record_count == 0 and task.checkpoint == 0:
                remaining = 1
            self.db.session.query(taxii2models.Job).filter(
                taxii2models.Job.id == task.job_id
            ).update(
                {
                    taxii2models.Job.status: "complete",
                    taxii2models.Job.completed_timestamp: now,
                    taxii2models.Job.total_count: max(
                        task.record_count, task.checkpoint + remaining
                    ),
                    taxii2models.Job.success_count: task.checkpoint,
                    taxii2models.Job.failure_count: remaining,
                    taxii2models.Job.pending_count: 0,
                },
                synchronize_session=False,
            )

        self._run_with_retry(_fail)
        log.error(
            "taxii2.async_queue.failed",
            task_id=str(claimed["id"]),
            collection_id=str(claimed["collection_id"]),
            operation=claimed["operation"],
            error=str(error),
        )

    def process_next_async_task(self, owner: Optional[str] = None) -> bool:
        """Claim and process one mutation; return False when the queue is idle."""

        claimed = self.claim_async_task(owner)
        if claimed is None:
            return False
        if claimed.pop("attempt_limit_reached", False):
            error = RuntimeError(
                "maximum async queue processing attempts "
                f"({self.async_queue['max_attempts']}) exhausted after lease recovery"
            )
            log.error(
                "taxii2.async_queue.retry_exhausted",
                task_id=str(claimed["id"]),
                attempt=claimed["attempt_count"],
                error=str(error),
            )
            self._fail_async_task(claimed, error)
            return True
        heartbeat_stop = threading.Event()
        task_id = claimed["id"]
        lease_token = claimed["token"]

        def _heartbeat():
            while not heartbeat_stop.wait(self.async_queue["renewal_seconds"]):
                try:
                    self.renew_async_task(task_id, lease_token)
                except AsyncQueueLeaseLost:
                    return
                except Exception:
                    log.exception(
                        "taxii2.async_queue.heartbeat_failed",
                        task_id=str(task_id),
                    )

        heartbeat = threading.Thread(
            target=_heartbeat,
            name=f"async-queue-heartbeat-{claimed['id']}",
            daemon=True,
        )
        heartbeat.start()
        try:
            payload = claimed.pop("payload", None)
            if payload is None:
                raise ValueError("async queue payload is missing")
            try:
                # json.loads accepts UTF-8 bytes. Avoid retaining a second
                # envelope-sized decoded string alongside the parsed objects.
                data = json.loads(payload)
            finally:
                del payload
            self.renew_async_task(task_id, lease_token)
            if claimed["operation"] == "upsert":
                objects = data.get("objects") if isinstance(data, dict) else None
                if isinstance(objects, list):
                    self._set_async_record_count(claimed, len(objects))
                validate_envelope(
                    data,
                    allow_custom=self.async_allow_custom_properties,
                )
                self._process_async_upsert(claimed, data)
            elif claimed["operation"] == "delete":
                self._process_async_delete(claimed, data)
            else:
                raise ValueError(
                    f"unsupported async operation {claimed['operation']!r}"
                )
            del data
            self._complete_async_task(claimed)
        except AsyncQueueLeaseLost:
            log.warning("taxii2.async_queue.lease_lost", task_id=str(claimed["id"]))
        except sqlalchemy.exc.DBAPIError as error:
            if error.connection_invalidated or isinstance(
                error, (sqlalchemy.exc.OperationalError, sqlalchemy.exc.InterfaceError)
            ):
                log.exception(
                    "taxii2.async_queue.transient_failure",
                    task_id=str(claimed["id"]),
                )
                self._retry_async_task(claimed, error)
            else:
                log.exception(
                    "taxii2.async_queue.terminal_database_failure",
                    task_id=str(claimed["id"]),
                )
                self._fail_async_task(claimed, error)
        except Exception as error:
            log.exception(
                "taxii2.async_queue.terminal_failure", task_id=str(claimed["id"])
            )
            self._fail_async_task(claimed, error)
        finally:
            heartbeat_stop.set()
            heartbeat.join(timeout=2)
        return True

    def wait_for_async_task(self, timeout: Optional[int] = None):
        """Wait for PostgreSQL NOTIFY, falling back to portable polling sleep."""

        timeout = timeout or self.async_queue["poll_interval_seconds"]
        if self.db.engine.dialect.name != "postgresql":
            time.sleep(timeout)
            return
        connection = None
        try:
            connection = self.db.engine.raw_connection()
            driver_connection = getattr(connection, "driver_connection", connection)
            try:
                driver_connection.autocommit = True
            except (AttributeError, TypeError):
                pass
            cursor = driver_connection.cursor()
            cursor.execute("LISTEN opentaxii_async_queue")
            try:
                driver_connection.commit()
            except Exception:
                pass
            select_module.select([driver_connection], [], [], timeout)
            poll = getattr(driver_connection, "poll", None)
            if poll:
                poll()
            cursor.close()
        except Exception:
            log.warning("taxii2.async_queue.listen_failed", exc_info=True)
            time.sleep(timeout)
        finally:
            if connection is not None:
                connection.close()

    def async_queue_cleanup(
        self, limit: int = 3, reconcile: bool = False
    ) -> Dict[str, int]:
        """Perform one bounded cleanup slice without a long admission lock."""

        limit = max(1, int(limit))

        def _cleanup_failures():
            now = self._database_now()
            capacity = (
                self.db.session.query(taxii2models.AsyncQueueCapacity)
                .filter(taxii2models.AsyncQueueCapacity.id == 1)
                .with_for_update()
                .one()
            )
            cutoff = now - datetime.timedelta(
                hours=self.async_queue["failure_retention_hours"]
            )
            expired = (
                self.db.session.query(
                    taxii2models.AsyncQueueFailure.id,
                    taxii2models.AsyncQueueFailure.payload_size,
                )
                .filter(taxii2models.AsyncQueueFailure.failed_at < cutoff)
                .order_by(taxii2models.AsyncQueueFailure.failed_at)
                .limit(limit)
                .with_for_update()
                .all()
            )
            if not expired:
                return 0
            failure_ids = [failure_id for failure_id, _ in expired]
            purged_bytes = sum(int(size) for _, size in expired)
            deleted = self.db.session.query(taxii2models.AsyncQueueFailure).filter(
                taxii2models.AsyncQueueFailure.id.in_(failure_ids)
            ).delete(synchronize_session=False)
            capacity.failed_bytes = max(0, capacity.failed_bytes - purged_bytes)
            return deleted

        def _cleanup_jobs(cleanup_limit):
            cutoff = self._database_now() - datetime.timedelta(
                hours=self.async_queue["status_retention_hours"]
            )
            job_ids = [
                job_id
                for (job_id,) in self.db.session.query(taxii2models.Job.id)
                .join(
                    taxii2models.AsyncQueueTask,
                    taxii2models.AsyncQueueTask.job_id == taxii2models.Job.id,
                )
                .filter(
                    taxii2models.Job.status == "complete",
                    taxii2models.Job.completed_timestamp < cutoff,
                )
                .order_by(taxii2models.Job.completed_timestamp)
                .limit(cleanup_limit)
                .all()
            ]
            if not job_ids:
                return 0
            task_ids = [
                task_id
                for (task_id,) in self.db.session.query(
                    taxii2models.AsyncQueueTask.id
                )
                .filter(taxii2models.AsyncQueueTask.job_id.in_(job_ids))
                .all()
            ]
            if task_ids:
                self.db.session.query(taxii2models.AsyncQueuePayload).filter(
                    taxii2models.AsyncQueuePayload.task_id.in_(task_ids)
                ).delete(synchronize_session=False)
            self.db.session.query(taxii2models.AsyncQueueTask).filter(
                taxii2models.AsyncQueueTask.job_id.in_(job_ids)
            ).delete(synchronize_session=False)
            self.db.session.query(taxii2models.JobDetail).filter(
                taxii2models.JobDetail.job_id.in_(job_ids)
            ).delete(synchronize_session=False)
            return self.db.session.query(taxii2models.Job).filter(
                taxii2models.Job.id.in_(job_ids)
            ).delete(synchronize_session=False)

        def _reconcile():
            capacity = (
                self.db.session.query(taxii2models.AsyncQueueCapacity)
                .filter(taxii2models.AsyncQueueCapacity.id == 1)
                .with_for_update()
                .one()
            )
            active_states = ("queued", "retry", "processing")
            active = (
                self.db.session.query(
                    taxii2models.AsyncQueueTask.collection_id,
                    func.count(taxii2models.AsyncQueueTask.id),
                    func.coalesce(
                        func.sum(taxii2models.AsyncQueueTask.payload_size), 0
                    ),
                )
                .filter(taxii2models.AsyncQueueTask.state.in_(active_states))
                .group_by(taxii2models.AsyncQueueTask.collection_id)
                .all()
            )
            expected_by_collection = {
                collection_id: int(count) for collection_id, count, _ in active
            }
            expected_queued_bytes = sum(int(size) for _, _, size in active)
            expected_failed_bytes = int(
                self.db.session.query(
                    func.coalesce(
                        func.sum(taxii2models.AsyncQueueFailure.payload_size), 0
                    )
                ).scalar()
            )
            reconciled = 0
            if (
                capacity.queued_bytes != expected_queued_bytes
                or capacity.failed_bytes != expected_failed_bytes
            ):
                log.error(
                    "taxii2.async_queue.capacity_reconciled",
                    queued_before=capacity.queued_bytes,
                    queued_after=expected_queued_bytes,
                    failed_before=capacity.failed_bytes,
                    failed_after=expected_failed_bytes,
                )
                capacity.queued_bytes = expected_queued_bytes
                capacity.failed_bytes = expected_failed_bytes
                reconciled += 1
            for queue_collection in self.db.session.query(
                taxii2models.AsyncQueueCollection
            ).with_for_update():
                expected = expected_by_collection.get(
                    queue_collection.collection_id, 0
                )
                if queue_collection.outstanding_tasks != expected:
                    log.error(
                        "taxii2.async_queue.collection_depth_reconciled",
                        collection_id=str(queue_collection.collection_id),
                        before=queue_collection.outstanding_tasks,
                        after=expected,
                    )
                    queue_collection.outstanding_tasks = expected
                    reconciled += 1
            return reconciled

        failure_count = self._run_with_retry(_cleanup_failures)
        remaining = max(0, limit - failure_count)
        jobs_deleted = (
            self._run_with_retry(lambda: _cleanup_jobs(remaining))
            if remaining
            else 0
        )
        reconciled = self._run_with_retry(_reconcile) if reconcile else 0
        return {
            "jobs": jobs_deleted,
            "failures": failure_count,
            "reconciled": reconciled,
        }

    def get_versions(
        self,
        collection_id: uuid.UUID,
        object_id: str,
        limit: Optional[int] = None,
        added_after: Optional[datetime.datetime] = None,
        next_kwargs: Optional[Dict] = None,
        match_spec_version: Optional[List[str]] = None,
    ) -> Tuple[Optional[List[entities.VersionRecord]], bool]:
        """
        Get all versions of single object from database.

        Should return `None` when object matching object_id doesn't exist.
        """
        if (
            not self.db.session.query(literal(True))
            .filter(
                self.db.session.query(taxii2models.STIXObject)
                .filter(
                    taxii2models.STIXObject.id == object_id,
                    taxii2models.STIXObject.collection_id == collection_id,
                )
                .exists()
            )
            .scalar()
        ):
            return (None, False)
        query, more = self._filtered_objects_query(
            collection_id=collection_id,
            limit=limit,
            added_after=added_after,
            next_kwargs=next_kwargs,
            match_id=[object_id],
            match_version=["all"],
            match_spec_version=match_spec_version,
        )
        query = query.options(
            load_only(
                taxii2models.STIXObject.date_added,
                taxii2models.STIXObject.version,
            )
        )
        items, more = self._materialize_page(query, limit)
        return (
            [
                entities.VersionRecord(
                    date_added=obj.date_added,
                    version=obj.version,
                )
                for obj in items
            ],
            more,
        )
