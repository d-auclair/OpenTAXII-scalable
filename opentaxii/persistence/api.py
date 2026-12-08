import datetime
import uuid
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Optional, Tuple, Union

from opentaxii.taxii2.entities import (
    ApiRoot,
    Collection,
    Job,
    ManifestRecord,
    STIXObject,
    VersionRecord,
)


@dataclass
class STIXObjectStream:
    """A consistent object iterator and the resources which own its snapshot.

    ``objects_are_serialized`` is an explicit trust boundary for persistence
    backends which produce complete JSON object texts themselves. Portable
    backends leave it disabled and yield dictionaries for the standard encoder.
    ``more`` and ``next_param`` carry pagination selected by the backend.
    Lazy streams may update them while ``objects`` is consumed. ``has_objects``
    is false only when the backend has already proved that the result is empty;
    ``None`` defers that decision to iteration.
    """

    objects: Iterable[Union[Dict, str]]
    date_added_first: Optional[datetime.datetime]
    date_added_last: Optional[datetime.datetime]
    close: Callable[[], None]
    objects_are_serialized: bool = False
    more: bool = False
    next_param: Optional[str] = None
    has_objects: Optional[bool] = None


class OpenTAXIIPersistenceAPI:
    """Abstract class that represents OpenTAXII Persistence API.

    This class defines required methods that need to exist in
    a specific Persistence API implementation.
    """

    def init_app(self, app):
        pass

    def create_service(self, service_entity):
        """Create a service.

        NOTE: Additional data management method that is not used
        in TAXII server logic but only in helper scripts.

        :param `opentaxii.taxii.entities.ServiceEntity` service_entity:
            service entity in question
        :return: updated service entity, with ID field not None
        :rtype: :py:class:`opentaxii.taxii.entities.ServiceEntity`
        """
        raise NotImplementedError()

    def update_service(self, obj):
        """Update service. To implement in subclass"""
        raise NotImplementedError()

    def delete_service(self, service_id):
        """Delete service. To implement in subclass"""
        raise NotImplementedError()

    def set_collection_services(self, collection_id, service_ids):
        """Set collection's services. To implement in subclass"""
        raise NotImplementedError()

    def create_collection(self, collection_entity):
        """Create a collection.

        NOTE: Additional data management method that is not used
        in TAXII server logic but only in helper scripts.

        :param `opentaxii.taxii.entities.CollectionEntity` collection_entity:
            collection entity in question
        :return: updated collection entity, with ID field not None
        :rtype: :py:class:`opentaxii.taxii.entities.CollectionEntity`
        """
        raise NotImplementedError()

    def attach_collection_to_services(self, collection_id, service_ids):
        """Attach collection to the services.

        NOTE: Additional data management method that is not used
        in TAXII server logic but only in helper scripts.

        :param str collection_id: collection entity in question
        :param list service_ids: collection entity in question
        :return: updated collection entity, with ID field not None
        :rtype: :py:class:`opentaxii.taxii.entities.CollectionEntity`
        """
        raise NotImplementedError()

    def get_services(self, collection_id=None):
        """Get configured services.

        :param str collection_id: get only services assigned to
                                  collection with provided ID

        :return: list of service entities.
        :rtype: list of :py:class:`opentaxii.taxii.entities.ServiceEntity`
        """
        raise NotImplementedError()

    def get_collections(self, service_id=None):
        """Get the collections. If `service_id` is provided, return collection
        attached to a service.

        :param str service_id: ID of a service in question

        :return: list of collection entities.
        :rtype: list of :py:class:`opentaxii.taxii.entities.CollectionEntity`
        """
        raise NotImplementedError()

    def get_collection(self, collection_name, service_id=None):
        """Get a collection by name and service ID.

        Collection name is unique globally, so can be used as a key.
        Method retrieves collection entity using collection name
        ``collection_name`` and service ID ``service_id`` as a composite key.

        :param str collection_name: a collection name
        :param str service_id: ID of a service

        :return: collection entity
        :rtype: :py:class:`opentaxii.taxii.entities.CollectionEntity`
        """
        raise NotImplementedError()

    def update_collection(self, collection_entity):
        """Update collection.

        :param `opentaxii.taxii.entities.CollectionEntity` collection_entity:
            collection entity object
        :return: updated collection entity
        :rtype: :py:class:`opentaxii.taxii.entities.CollectionEntity`
        """
        raise NotImplementedError()

    def delete_collection(self, collection_name):
        """Delete collection.

        :param int collection_id: id of a collection object
        """
        pass

    def create_inbox_message(self, inbox_message_entity):
        """Create an inbox message.

        :param `opentaxii.taxii.entities.InboxMessageEntity` \
            inbox_message_entity: inbox message entity in question
        :return: updated inbox message entity
        :rtype: :py:class:`opentaxii.taxii.entities.InboxMessageEntity`
        """
        raise NotImplementedError()

    def create_content_block(
        self, content_block_entity, collection_ids=None, service_id=None
    ):
        """Create a content block.

        :param `opentaxii.taxii.entities.ContentBlockEntity` \
            content_block_entity: content block in question
        :param list collection_ids: a list of collection IDs as strings
        :param str service_id: ID of an inbox service via which content
            block was created

        :return: updated content block entity
        :rtype: :py:class:`opentaxii.taxii.entities.ContentBlockEntity`
        """
        raise NotImplementedError()

    def get_content_blocks_count(
        self, collection_id, start_time=None, end_time=None, bindings=None
    ):
        """Get a count of the content blocks associated with a collection.

        :param str collection_id: ID fo a collection in question
        :param datetime start_time: start of a time frame
        :param datetime end_time: end of a time frame
        :param list bindings: list of
            :py:class:`opentaxii.taxii.entities.ContentBindingEntity`

        :return: content block count
        :rtype: int
        """
        raise NotImplementedError()

    def get_content_blocks(
        self,
        collection_id,
        start_time=None,
        end_time=None,
        bindings=None,
        offset=0,
        limit=10,
    ):
        """Get the content blocks associated with a collection.

        :param str collection_id: ID fo a collection in question
        :param datetime start_time: start of a time frame
        :param datetime end_time: end of a time frame
        :param list bindings: list of
            :py:class:`opentaxii.taxii.entities.ContentBindingEntity`
        :param int offset: result set offset
        :param int limit: result set max size

        :return: content blocks list
        :rtype: list of :py:class:`opentaxii.taxii.entities.ContentBlockEntity`
        """
        raise NotImplementedError()

    def create_result_set(self, result_set_entity):
        """Create a result set.

        :param `opentaxii.taxii.entities.ResultSetEntity` result_set_entity:
            result set entity in question

        :return: updated result set entity
        :rtype: :py:class:`opentaxii.taxii.entities.ResultSetEntity`
        """
        raise NotImplementedError()

    def get_result_set(self, result_set_id):
        """Get a result set entity by ID.

        :param str result_set_id: ID of a result set.

        :return: result set entity
        :rtype: :py:class:`opentaxii.taxii.entities.ResultSetEntity`
        """
        raise NotImplementedError()

    def create_subscription(self, subscription_entity):
        """Create a subscription.

        :param `opentaxii.taxii.entities.SubscriptionEntity` \
            subscription_entity: subscription entity in question.

        :return: updated subscription entity
        :rtype: :py:class:`opentaxii.taxii.entities.SubscriptionEntity`
        """
        raise NotImplementedError()

    def get_subscription(self, subscription_id):
        """Get a subscription entity by ID.

        :param str subscription_id: ID of a subscription

        :return: subscription entity
        :rtype: :py:class:`opentaxii.taxii.entities.SubscriptionEntity`
        """
        raise NotImplementedError()

    def get_subscriptions(self, service_id):
        """Get the subscriptions attached to/created via a service.

        :param str service_id: ID of a service

        :return: list of subscription entities
        :rtype: list of :py:class:`opentaxii.taxii.entities.SubscriptionEntity`
        """
        raise NotImplementedError()

    def update_subscription(self, subscription_entity):
        """Update a subscription status.

        :param `opentaxii.taxii.entities.SubscriptionEntity` \
            subscription_entity: subscription entity in question

        :return: updated subscription entity
        :rtype: :py:class:`opentaxii.taxii.entities.SubscriptionEntity`
        """
        raise NotImplementedError()

    def get_domain(self, service_id):
        """Get configured domain needed to create absolute URLs.

        Returns `None` by default.

        :param str service_id: ID of a service
        """
        return None

    def delete_content_blocks(
        self, collection_name, start_time, end_time=None, with_messages=False
    ):
        """Delete content blocks in a specified collection with
        timestamp label in a specified time frame.

        :param str collection_name: collection name
        :param datetime start_time: exclusive beginning of a timeframe
        :param datetime end_time: inclusive end of a timeframe
        :param bool with_messages: delete related inbox messages
        """
        pass


class OpenTAXII2PersistenceAPI:
    """
    Abstract class that represents OpenTAXII Persistence API.

    Stub, pending implementation.
    """

    def init_app(self, app):
        pass

    @staticmethod
    def get_next_param(kwargs: Dict) -> str:
        """
        Get value for `next` based on :class:`Dict` instance.

        :param :class:`Dict` kwargs: The dict to base the `next` param on

        :return: The value to use as `next` param
        :rtype: str
        """
        raise NotImplementedError

    @staticmethod
    def parse_next_param(next_param: str) -> Dict:
        """
        Parse provided `next_param` into kwargs to be used to filter stix objects.
        """
        raise NotImplementedError

    def get_api_roots(self) -> List[ApiRoot]:
        """
        Parse provided `next_param` into kwargs to be used to filter stix objects.
        """
        raise NotImplementedError

    def get_api_root(self, api_root_id: uuid.UUID) -> Optional[ApiRoot]:
        raise NotImplementedError

    def get_job_and_details(
        self, api_root_id: uuid.UUID, job_id: uuid.UUID
    ) -> Optional[Job]:
        raise NotImplementedError

    def get_collections(self, api_root_id: uuid.UUID) -> List[Collection]:
        raise NotImplementedError

    def get_collection(
        self, api_root_id: uuid.UUID, collection_id_or_alias: str
    ) -> Optional[Collection]:
        raise NotImplementedError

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
    ) -> Tuple[List[ManifestRecord], bool]:
        raise NotImplementedError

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
    ) -> Tuple[List[STIXObject], bool, Optional[str]]:
        raise NotImplementedError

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
        """Return a backend-owned stream, or ``None`` for materialized fallback."""

        return None

    def add_objects(
        self,
        api_root_id: uuid.UUID,
        collection_id: uuid.UUID,
        objects: Optional[List[Dict]],
        payload_bytes: Optional[bytes] = None,
    ) -> Job:
        raise NotImplementedError

    def get_object(
        self,
        collection_id: uuid.UUID,
        object_id: str,
        limit: Optional[int] = None,
        added_after: Optional[datetime.datetime] = None,
        next_kwargs: Optional[Dict] = None,
        match_version: Optional[List[str]] = None,
        match_spec_version: Optional[List[str]] = None,
    ) -> Tuple[Optional[List[STIXObject]], bool, Optional[str]]:
        """
        Get single object from database.

        Should return `None` when object matching object_id doesn't exist.
        """
        raise NotImplementedError

    def delete_object(
        self,
        collection_id: uuid.UUID,
        object_id: str,
        match_version: Optional[List[str]] = None,
        match_spec_version: Optional[List[str]] = None,
    ) -> None:
        raise NotImplementedError

    def delete_objects(
        self,
        collection_id: uuid.UUID,
        object_ids: List[str],
        match_version: Optional[List[str]] = None,
        match_spec_version: Optional[List[str]] = None,
    ) -> int:
        """Delete several objects, with a portable fallback for custom APIs."""
        for object_id in dict.fromkeys(object_ids):
            self.delete_object(
                collection_id=collection_id,
                object_id=object_id,
                match_version=match_version,
                match_spec_version=match_spec_version,
            )
        return len(set(object_ids))

    def get_versions(
        self,
        collection_id: uuid.UUID,
        object_id: str,
        limit: Optional[int] = None,
        added_after: Optional[datetime.datetime] = None,
        next_kwargs: Optional[Dict] = None,
        match_spec_version: Optional[List[str]] = None,
    ) -> Tuple[Optional[List[VersionRecord]], bool]:
        """
        Get all versions of single object from database.

        Should return `None` when object matching object_id doesn't exist.
        """
        raise NotImplementedError
