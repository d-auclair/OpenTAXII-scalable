import datetime
import json
import logging
from typing import cast
from unittest.mock import Mock, patch
from uuid import uuid4

import pytest

from opentaxii.persistence.async_queue import AsyncQueueFull
from opentaxii.persistence.sqldb.api import Taxii2SQLDatabaseAPI
from opentaxii.persistence.sqldb.taxii2models import (
    AsyncQueueCapacity,
    AsyncQueueFailure,
    AsyncQueuePayload,
    AsyncQueueTask,
    Job,
    JobDetail,
    STIXObject,
)
from opentaxii.taxii2 import entities
from opentaxii.taxii2.utils import get_object_version
from tests.taxii2.utils import (
    API_ROOTS,
    API_ROOTS_WITH_DEFAULT,
    API_ROOTS_WITHOUT_DEFAULT,
    COLLECTIONS,
    GET_API_ROOT_MOCK,
    GET_COLLECTION_MOCK,
    GET_COLLECTIONS_MOCK,
    GET_JOB_AND_DETAILS_MOCK,
    GET_MANIFEST_MOCK,
    GET_OBJECT_MOCK,
    GET_OBJECTS_MOCK,
    GET_VERSIONS_MOCK,
    JOBS,
    NOW,
    STIX_OBJECTS,
)


def test_stream_idle_timeout_preserves_existing_setting(taxii2_sqldb_api):
    session = Mock()
    session.execute.return_value.scalar_one_or_none.return_value = "1200000"

    taxii2_sqldb_api._ensure_postgresql_stream_idle_timeout(session)

    assert session.execute.call_count == 1


@pytest.mark.parametrize(
    ("match_version", "alias", "direction"),
    [
        (["first"], "oso_min", "ASC"),
        (["last"], "oso_max", "DESC"),
    ],
)
def test_version_extrema_use_single_index_endpoint_probe(
    taxii2_sqldb_api,
    match_version,
    alias,
    direction,
):
    query = taxii2_sqldb_api._objects_query(COLLECTIONS[5].id, ordered=False)
    query = taxii2_sqldb_api._apply_match_version(
        query,
        COLLECTIONS[5].id,
        match_version,
    )
    sql = str(query.statement)

    assert "max(" not in sql.lower()
    assert "min(" not in sql.lower()
    assert f"ORDER BY {alias}.version {direction}" in sql
    assert "LIMIT" in sql


def test_next_filter_uses_composite_index_row_comparison(taxii2_sqldb_api):
    query = taxii2_sqldb_api._objects_query(COLLECTIONS[5].id, ordered=True)
    query = taxii2_sqldb_api._apply_next_kwargs(
        query,
        COLLECTIONS[5].id,
        {
            "date_added": STIX_OBJECTS[0].date_added,
            "id": STIX_OBJECTS[0].id,
        },
    )
    sql = str(query.statement)

    assert (
        "collection_id, opentaxii_stixobject.date_added, "
        "opentaxii_stixobject.id) >" in sql
    )


def test_postgresql_object_reads_disable_incremental_sort(taxii2_sqldb_api):
    session = Mock()

    with patch.object(
        taxii2_sqldb_api, "_ensure_postgresql_stream_idle_timeout"
    ) as ensure_timeout:
        taxii2_sqldb_api._configure_postgresql_object_read(session)

    setting_sql = str(session.execute.call_args.args[0])
    assert "enable_incremental_sort" in setting_sql
    assert "set_config" in setting_sql
    ensure_timeout.assert_called_once_with(session)


def test_stream_idle_timeout_raises_existing_setting_to_configured_minimum(
    taxii2_sqldb_api,
):
    session = Mock()
    session.execute.return_value.scalar_one_or_none.return_value = "60000"

    with patch("opentaxii.persistence.sqldb.api.log.warning") as warning:
        taxii2_sqldb_api._ensure_postgresql_stream_idle_timeout(session)

    assert session.execute.call_count == 2
    assert session.execute.call_args.args[1] == {
        "timeout": f"{taxii2_sqldb_api.stream_idle_transaction_timeout_seconds}s"
    }
    warning.assert_called_once_with(
        "taxii2.stream_idle_transaction_timeout.raised_to_minimum",
        effective_seconds=60,
        configured_minimum_seconds=(
            taxii2_sqldb_api.stream_idle_transaction_timeout_seconds
        ),
    )


def test_stream_idle_timeout_sets_transaction_local_minimum(taxii2_sqldb_api):
    session = Mock()
    session.execute.return_value.scalar_one_or_none.return_value = "0"

    taxii2_sqldb_api._ensure_postgresql_stream_idle_timeout(session)

    assert session.execute.call_count == 2
    assert session.execute.call_args.args[1] == {
        "timeout": f"{taxii2_sqldb_api.stream_idle_transaction_timeout_seconds}s"
    }


def test_bounded_page_enforces_idle_transaction_timeout(taxii2_sqldb_api):
    events = []

    connection_factory = Mock()
    connection = connection_factory.execution_options.return_value
    session = Mock()
    query = Mock()
    query.with_entities.return_value.all.return_value = []

    def filtered_query(**kwargs):
        events.append("query-executed")
        return query, None

    with (
        patch.object(
            taxii2_sqldb_api.db.engine,
            "connect",
            return_value=connection_factory,
        ),
        patch("opentaxii.persistence.sqldb.api.Session", return_value=session),
        patch.object(
            taxii2_sqldb_api,
            "_filtered_objects_query",
            side_effect=filtered_query,
        ),
        patch.object(
            taxii2_sqldb_api, "_ensure_postgresql_stream_idle_timeout"
        ) as ensure_timeout,
    ):
        page = taxii2_sqldb_api._get_serialized_object_page(
            collection_id=COLLECTIONS[5].id,
            limit=500,
        )

    ensure_timeout.assert_called_once_with(session)
    session.close.assert_not_called()
    assert events == []
    assert list(page.objects) == []
    assert events == ["query-executed"]
    session.close.assert_called_once_with()
    assert page.has_objects is False


def test_bounded_page_uses_small_keyset_queries(taxii2_sqldb_api):
    taxii2_sqldb_api.page_objects_batch_size = 2
    connection_factory = Mock()
    connection = connection_factory.execution_options.return_value
    session = Mock()
    query = Mock()
    rows = query.with_entities.return_value.all
    object_rows = [
        (
            NOW + datetime.timedelta(seconds=index),
            f"indicator--{index}",
            "indicator",
            "2.1",
            "{}",
        )
        for index in range(4)
    ]
    rows.side_effect = [object_rows[:1], object_rows[1:3]]

    with (
        patch.object(
            taxii2_sqldb_api.db.engine,
            "connect",
            return_value=connection_factory,
        ),
        patch("opentaxii.persistence.sqldb.api.Session", return_value=session),
        patch.object(
            taxii2_sqldb_api,
            "_filtered_objects_query",
            return_value=(query, None),
        ) as filtered_query,
        patch.object(
            taxii2_sqldb_api, "_ensure_postgresql_stream_idle_timeout"
        ),
    ):
        page = taxii2_sqldb_api._get_serialized_object_page(
            collection_id=COLLECTIONS[5].id,
            limit=3,
        )
        objects = [json.loads(item) for item in page.objects]

    assert [item["id"] for item in objects] == [
        "indicator--0",
        "indicator--1",
        "indicator--2",
    ]
    assert [
        call.kwargs["limit"] for call in filtered_query.call_args_list
    ] == [1, 2]
    assert filtered_query.call_args_list[0].kwargs["next_kwargs"] is None
    assert (
        filtered_query.call_args_list[0].kwargs["include_lookahead"] is False
    )
    assert filtered_query.call_args_list[1].kwargs["next_kwargs"] == {
        "date_added": object_rows[0][0],
        "id": object_rows[0][1],
    }
    assert page.more is True
    assert page.next_param == taxii2_sqldb_api.get_next_param(
        {"date_added": object_rows[2][0], "id": object_rows[2][1]}
    )
    session.close.assert_called_once_with()


def test_object_stream_closes_preliminary_request_transaction(taxii2_sqldb_api):
    expected_page = Mock()
    events = []

    with (
        patch.object(taxii2_sqldb_api.db.engine.dialect, "name", "postgresql"),
        patch.object(taxii2_sqldb_api.db.session, "remove") as remove_session,
        patch.object(
            taxii2_sqldb_api,
            "_get_serialized_object_page",
        ) as get_page,
    ):
        remove_session.side_effect = lambda: events.append("remove_session")
        get_page.side_effect = lambda **kwargs: (
            events.append("get_page") or expected_page
        )
        page = taxii2_sqldb_api.get_objects_stream(
            collection_id=COLLECTIONS[5].id,
            limit=500,
        )

    assert page is expected_page
    assert events == ["remove_session", "get_page"]
    remove_session.assert_called_once_with()
    get_page.assert_called_once()


def test_object_stream_without_limit_ignores_page_byte_budget(taxii2_sqldb_api):
    class UnboundedStreamSelected(Exception):
        pass

    taxii2_sqldb_api.max_page_bytes = 1
    with (
        patch.object(taxii2_sqldb_api.db.engine.dialect, "name", "postgresql"),
        patch.object(taxii2_sqldb_api.db.session, "remove") as remove_session,
        patch.object(
            taxii2_sqldb_api,
            "_get_serialized_object_page",
        ) as get_page,
        patch.object(
            taxii2_sqldb_api.db.engine,
            "connect",
            side_effect=UnboundedStreamSelected,
        ),
        pytest.raises(UnboundedStreamSelected),
    ):
        taxii2_sqldb_api.get_objects_stream(
            collection_id=COLLECTIONS[5].id,
        )

    remove_session.assert_called_once_with()
    get_page.assert_not_called()


@pytest.mark.parametrize(
    ["db_api_roots"],
    [
        pytest.param(
            API_ROOTS_WITHOUT_DEFAULT,  # db_api_roots
            id="without default",
        ),
        pytest.param(
            API_ROOTS_WITH_DEFAULT,  # db_api_roots
            id="with default",
        ),
    ],
    indirect=["db_api_roots"],
)
def test_get_api_roots(taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_api_roots):
    response = taxii2_sqldb_api.get_api_roots()
    assert response == [api_root for api_root in db_api_roots]


@pytest.mark.parametrize(
    ["api_root_id"],
    [
        pytest.param(
            API_ROOTS[0].id,  # api_root_id
            id="first",
        ),
        pytest.param(
            API_ROOTS[1].id,  # api_root_id
            id="second",
        ),
        pytest.param(
            str(uuid4()),  # api_root_id
            id="unknown",
        ),
    ],
)
def test_get_api_root(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_api_roots, api_root_id
):
    response = taxii2_sqldb_api.get_api_root(api_root_id)
    assert response == GET_API_ROOT_MOCK(api_root_id)


@pytest.mark.parametrize(
    ["api_root_id", "job_id"],
    [
        pytest.param(
            API_ROOTS[0].id,  # api_root_id
            JOBS[0].id,  # job_id
            id="first",
        ),
        pytest.param(
            API_ROOTS[0].id,  # api_root_id
            JOBS[1].id,  # job_id
            id="second",
        ),
        pytest.param(
            API_ROOTS[0].id,  # api_root_id
            JOBS[2].id,  # job_id
            id="wrong api root",
        ),
        pytest.param(
            str(uuid4()),  # api_root_id
            JOBS[0].id,  # job_id
            id="unknown api root",
        ),
        pytest.param(
            API_ROOTS[0].id,  # api_root_id
            str(uuid4()),  # job_id
            id="unknown job id",
        ),
    ],
)
def test_get_job_and_details(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_jobs, api_root_id, job_id
):
    response = taxii2_sqldb_api.get_job_and_details(api_root_id, job_id)
    assert response == GET_JOB_AND_DETAILS_MOCK(api_root_id, job_id)


@pytest.mark.parametrize(
    ["api_root_id"],
    [
        pytest.param(
            API_ROOTS[0].id,
            id="first",
        ),
        pytest.param(
            API_ROOTS[1].id,
            id="second",
        ),
        pytest.param(
            str(uuid4()),
            id="unknown",
        ),
    ],
)
def test_get_collections(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections, api_root_id
):
    response = taxii2_sqldb_api.get_collections(api_root_id)
    assert response == GET_COLLECTIONS_MOCK(api_root_id)


@pytest.mark.parametrize(
    ["api_root_id", "collection_id_or_alias"],
    [
        pytest.param(
            API_ROOTS[0].id,
            COLLECTIONS[0].id,
            id="first",
        ),
        pytest.param(
            API_ROOTS[0].id,
            COLLECTIONS[1].id,
            id="second",
        ),
        pytest.param(
            API_ROOTS[0].id,
            COLLECTIONS[5].alias,
            id="alias",
        ),
        pytest.param(
            API_ROOTS[1].id,
            COLLECTIONS[0].id,
            id="wrong api root",
        ),
        pytest.param(
            uuid4(),
            COLLECTIONS[0].id,
            id="unknown api root",
        ),
        pytest.param(
            API_ROOTS[0].id,
            uuid4(),
            id="unknown collection id",
        ),
    ],
)
def test_get_collection(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI,
    db_collections,
    api_root_id,
    collection_id_or_alias,
):
    response = taxii2_sqldb_api.get_collection(api_root_id, str(collection_id_or_alias))
    assert response == GET_COLLECTION_MOCK(api_root_id, str(collection_id_or_alias))


@pytest.mark.parametrize(
    [
        "collection_id",
        "limit",
        "added_after",
        "next_kwargs",
        "match_id",
        "match_type",
        "match_version",
        "match_spec_version",
    ],
    [
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="default",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            1,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="limit low",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            2,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="limit exact",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            999,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="limit high",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            NOW,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="added_after",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            {
                "id": STIX_OBJECTS[0].id,
                "date_added": STIX_OBJECTS[0].date_added,
            },  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="next_kwargs",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [STIX_OBJECTS[0].id],  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="match_id",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [obj.id for obj in STIX_OBJECTS[:3]],  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="match_id multiple",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            [STIX_OBJECTS[0].type],  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="match_type",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            [obj.type for obj in STIX_OBJECTS[:3]],  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="match_type multiple",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            [STIX_OBJECTS[0].version],  # match_version
            None,  # match_spec_version
            id="version [0]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            [STIX_OBJECTS[1].version],  # match_version
            None,  # match_spec_version
            id="version [1]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            [STIX_OBJECTS[2].version],  # match_version
            None,  # match_spec_version
            id="version [2]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            [STIX_OBJECTS[0].version, STIX_OBJECTS[2].version],  # match_version
            None,  # match_spec_version
            id="version [0, 2]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            ["first"],  # match_version
            None,  # match_spec_version
            id="version first",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            ["last"],  # match_version
            None,  # match_spec_version
            id="version last",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            ["all"],  # match_version
            None,  # match_spec_version
            id="version all",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            ["first", "last"],  # match_version
            None,  # match_spec_version
            id="version first, last",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            [STIX_OBJECTS[2].version, "last"],  # match_version
            None,  # match_spec_version
            id="version [2], last",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            [STIX_OBJECTS[0].spec_version],  # match_spec_version
            id="spec_version [0]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            [STIX_OBJECTS[1].spec_version],  # match_spec_version
            id="spec_version [1]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            [
                STIX_OBJECTS[0].spec_version,
                STIX_OBJECTS[1].spec_version,
            ],  # match_spec_version
            id="spec_version [0, 1]",
        ),
    ],
)
def test_get_manifest(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI,
    db_stix_objects,
    collection_id,
    limit,
    added_after,
    next_kwargs,
    match_id,
    match_type,
    match_version,
    match_spec_version,
):
    response = taxii2_sqldb_api.get_manifest(
        collection_id=collection_id,
        limit=limit,
        added_after=added_after,
        next_kwargs=next_kwargs,
        match_id=match_id,
        match_type=match_type,
        match_version=match_version,
        match_spec_version=match_spec_version,
    )
    assert response == GET_MANIFEST_MOCK(
        collection_id=collection_id,
        limit=limit,
        added_after=added_after,
        next_kwargs=next_kwargs,
        match_id=match_id,
        match_type=match_type,
        match_version=match_version,
        match_spec_version=match_spec_version,
    )


@pytest.mark.parametrize(
    [
        "collection_id",
        "limit",
        "added_after",
        "next_kwargs",
        "match_id",
        "match_type",
        "match_version",
        "match_spec_version",
    ],
    [
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="default",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            1,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="limit low",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            2,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="limit exact",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            999,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="limit high",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            NOW,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="added_after",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            {
                "id": STIX_OBJECTS[0].id,
                "date_added": STIX_OBJECTS[0].date_added,
            },  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="next_kwargs",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [STIX_OBJECTS[0].id],  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="match_id",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [obj.id for obj in STIX_OBJECTS[:3]],  # match_id
            None,  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="match_id multiple",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            [STIX_OBJECTS[0].type],  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="match_type",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            [obj.type for obj in STIX_OBJECTS[:3]],  # match_type
            None,  # match_version
            None,  # match_spec_version
            id="match_type multiple",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            [STIX_OBJECTS[0].version],  # match_version
            None,  # match_spec_version
            id="version [0]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            [STIX_OBJECTS[1].version],  # match_version
            None,  # match_spec_version
            id="version [1]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            [STIX_OBJECTS[2].version],  # match_version
            None,  # match_spec_version
            id="version [2]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            [STIX_OBJECTS[0].version, STIX_OBJECTS[2].version],  # match_version
            None,  # match_spec_version
            id="version [0, 2]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            ["first"],  # match_version
            None,  # match_spec_version
            id="version first",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            ["last"],  # match_version
            None,  # match_spec_version
            id="version last",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            ["all"],  # match_version
            None,  # match_spec_version
            id="version all",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            ["first", "last"],  # match_version
            None,  # match_spec_version
            id="version first, last",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            [STIX_OBJECTS[2].version, "last"],  # match_version
            None,  # match_spec_version
            id="version [2], last",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            [STIX_OBJECTS[0].spec_version],  # match_spec_version
            id="spec_version [0]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            [STIX_OBJECTS[1].spec_version],  # match_spec_version
            id="spec_version [1]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_id
            None,  # match_type
            None,  # match_version
            [
                STIX_OBJECTS[0].spec_version,
                STIX_OBJECTS[1].spec_version,
            ],  # match_spec_version
            id="spec_version [0, 1]",
        ),
    ],
)
def test_get_objects(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI,
    db_stix_objects,
    collection_id,
    limit,
    added_after,
    next_kwargs,
    match_id,
    match_type,
    match_version,
    match_spec_version,
):
    response = taxii2_sqldb_api.get_objects(
        collection_id=collection_id,
        limit=limit,
        added_after=added_after,
        next_kwargs=next_kwargs,
        match_id=match_id,
        match_type=match_type,
        match_version=match_version,
        match_spec_version=match_spec_version,
    )
    assert response == GET_OBJECTS_MOCK(
        collection_id=collection_id,
        limit=limit,
        added_after=added_after,
        next_kwargs=next_kwargs,
        match_id=match_id,
        match_type=match_type,
        match_version=match_version,
        match_spec_version=match_spec_version,
    )


def test_byte_bounded_page_stops_before_exceeding_budget():
    page, more, encoded_bytes, stop_reason, oversized = (
        Taxii2SQLDatabaseAPI._take_byte_bounded_page(
            iter(("aaaa", "bbbb", "cccc")),
            limit=None,
            max_page_bytes=10,
            item_size=len,
        )
    )

    assert page == ["aaaa", "bbbb"]
    assert more is True
    assert encoded_bytes == 10  # Two objects plus the separating comma and space.
    assert stop_reason == "bytes"
    assert oversized is False


def test_byte_bounded_page_allows_one_oversized_object():
    page, more, encoded_bytes, stop_reason, oversized = (
        Taxii2SQLDatabaseAPI._take_byte_bounded_page(
            iter(("oversized", "later")),
            limit=100,
            max_page_bytes=4,
            item_size=len,
        )
    )

    assert page == ["oversized"]
    assert more is True
    assert encoded_bytes == len("oversized")
    assert stop_reason == "bytes"
    assert oversized is True


def test_unbounded_materialized_objects_ignore_page_byte_budget(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_stix_objects
):
    taxii2_sqldb_api.max_page_bytes = 1
    with patch.object(
        taxii2_sqldb_api,
        "_take_byte_bounded_page",
        wraps=taxii2_sqldb_api._take_byte_bounded_page,
    ) as take_page:
        objects, more, next_param = taxii2_sqldb_api.get_objects(
            collection_id=COLLECTIONS[5].id,
        )

    assert objects
    assert more is False
    assert next_param is None
    assert take_page.call_args.args[2] == 0


def test_serialized_object_text_combines_identity_without_reencoding_payload():
    serialized = Taxii2SQLDatabaseAPI._serialized_object_text(
        "indicator--one",
        "indicator",
        "2.1",
        '{"description": "large \\u2603", "labels": ["one", "two"]}',
    )

    assert json.loads(serialized) == {
        "id": "indicator--one",
        "type": "indicator",
        "spec_version": "2.1",
        "description": "large ☃",
        "labels": ["one", "two"],
    }


def test_get_objects_byte_budget_advances_with_next(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_stix_objects
):
    taxii2_sqldb_api.max_page_bytes = 1

    first, more, next_param = taxii2_sqldb_api.get_objects(
        collection_id=COLLECTIONS[5].id,
        limit=100,
    )

    assert len(first) == 1
    assert more is True
    assert next_param is not None

    second, _, _ = taxii2_sqldb_api.get_objects(
        collection_id=COLLECTIONS[5].id,
        limit=100,
        next_kwargs=taxii2_sqldb_api.parse_next_param(next_param),
    )

    assert second
    assert second[0].id != first[0].id


def test_get_objects_stream(taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_stix_objects):
    stream = taxii2_sqldb_api.get_objects_stream(
        collection_id=COLLECTIONS[5].id,
        match_version=["all"],
    )
    if taxii2_sqldb_api.db.engine.dialect.name != "postgresql":
        assert stream is None
        return

    expected, _, _ = GET_OBJECTS_MOCK(
        collection_id=COLLECTIONS[5].id,
        match_version=["all"],
    )
    assert stream is not None
    assert stream.objects_are_serialized is True
    try:
        serialized_objects = list(stream.objects)
        assert all(isinstance(obj, str) for obj in serialized_objects)
        assert [json.loads(cast(str, obj)) for obj in serialized_objects] == [
            {
                "id": obj.id,
                "type": obj.type,
                "spec_version": obj.spec_version,
                **obj.serialized_data,
            }
            for obj in expected
        ]
        assert stream.date_added_first == min(obj.date_added for obj in expected)
        assert stream.date_added_last == max(obj.date_added for obj in expected)
    finally:
        stream.close()


def test_stream_date_added_bounds_use_filtered_ordering(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI,
    db_stix_objects,
):
    query, _ = taxii2_sqldb_api._filtered_objects_query(
        collection_id=COLLECTIONS[5].id,
        added_after=NOW,
        match_version=["all"],
        ordered=False,
    )

    assert taxii2_sqldb_api._stream_date_added_bounds(query) == (
        NOW + datetime.timedelta(seconds=2),
        NOW + datetime.timedelta(seconds=3),
    )

    empty_query, _ = taxii2_sqldb_api._filtered_objects_query(
        collection_id=COLLECTIONS[5].id,
        added_after=NOW + datetime.timedelta(days=1),
        match_version=["all"],
        ordered=False,
    )
    assert taxii2_sqldb_api._stream_date_added_bounds(empty_query) == (None, None)


def test_get_objects_stream_closes_cursor_before_transaction(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI,
    db_stix_objects,
    caplog,
):
    stream = taxii2_sqldb_api.get_objects_stream(
        collection_id=COLLECTIONS[5].id,
        match_version=["all"],
    )
    if taxii2_sqldb_api.db.engine.dialect.name != "postgresql":
        assert stream is None
        return

    assert stream is not None
    with caplog.at_level(logging.ERROR, logger="sqlalchemy.pool.impl.QueuePool"):
        objects = iter(stream.objects)
        next(objects)
        objects.close()
        stream.close()

    assert not any(
        "Error closing cursor" in record.getMessage() for record in caplog.records
    )


@pytest.mark.parametrize(
    [
        "api_root_id",
        "collection_id",
        "objects",
    ],
    [
        pytest.param(
            API_ROOTS[0].id,  # api_root_id
            COLLECTIONS[5].id,  # collection_id
            [
                {
                    "type": "indicator",
                    "spec_version": "2.1",
                    "id": "indicator--8e2e2d2b-17d4-4cbf-938f-98ee46b3cd3f",
                    "created_by_ref": "identity--f431f809-377b-45e0-aa1c-6a4751cae5ff",
                    "created": "2016-04-06T20:03:48.000Z",
                    "modified": "2016-04-06T20:03:48.000Z",
                    "indicator_types": ["malicious-activity"],
                    "name": "Poison Ivy Malware",
                    "description": "This file is part of Poison Ivy",
                    "pattern": "[ file:hashes.'SHA-256' = "
                    "'4bac27393bdd9777ce02453256c5577cd02275510b2227f473d03f533924f877' ]",
                    "pattern_type": "stix",
                    "valid_from": "2016-01-01T00:00:00Z",
                }
            ],  # objects
            id="single-object-version-modified",
        ),
        pytest.param(
            API_ROOTS[0].id,  # api_root_id
            COLLECTIONS[5].id,  # collection_id
            [
                {
                    "definition": {
                        "statement": "Copyright 2015-2025, The MITRE Corporation. [...]"
                    },
                    "id": "marking-definition--fa42a846-8d90-4e51-bc29-71d5b4802168",
                    "type": "marking-definition",
                    "created": "2017-06-01T00:00:00.000Z",
                    "created_by_ref": "identity--c78cb6e5-0c4b-4611-8297-d1b8b55e40b5",
                    "definition_type": "statement",
                    "spec_version": "2.1",
                }
            ],  # objects
            id="single-object-version-created",
        ),
        pytest.param(
            API_ROOTS[0].id,  # api_root_id
            COLLECTIONS[5].id,  # collection_id
            [
                {
                    "type": "x-no-version",
                    "id": "x-no-version--5e113376-8a13-432d-b711-92f566ebbd92",
                    "spec_version": "2.1",
                }
            ],  # objects
            id="single-object-version-created",
        ),
        pytest.param(
            API_ROOTS[0].id,  # api_root_id
            COLLECTIONS[5].id,  # collection_id
            [
                {
                    "type": "relationship",
                    "spec_version": "2.1",
                    "id": "relationship--44298a74-ba52-4f0c-87a3-1824e67d7fad",
                    "created_by_ref": "identity--f431f809-377b-45e0-aa1c-6a4751cae5ff",
                    "created": "2016-04-06T20:06:37.000Z",
                    "modified": "2016-04-06T20:06:37.000Z",
                    "relationship_type": "indicates",
                    "source_ref": "indicator--8e2e2d2b-17d4-4cbf-938f-98ee46b3cd3f",
                    "target_ref": "malware--31b940d4-6f7f-459a-80ea-9c1f17b5891b",
                },
                {
                    "type": "malware",
                    "spec_version": "2.1",
                    "id": "malware--31b940d4-6f7f-459a-80ea-9c1f17b5891b",
                    "is_family": True,
                    "created": "2016-04-06T20:07:09.000Z",
                    "modified": "2016-04-06T20:07:09.000Z",
                    "created_by_ref": "identity--f431f809-377b-45e0-aa1c-6a4751cae5ff",
                    "name": "Poison Ivy",
                    "malware_types": ["trojan"],
                },
            ],  # objects
            id="multiple objects",
        ),
        pytest.param(
            API_ROOTS[0].id,  # api_root_id
            COLLECTIONS[5].id,  # collection_id
            [
                {
                    "id": STIX_OBJECTS[0].id,
                    "type": STIX_OBJECTS[0].type,
                    "spec_version": STIX_OBJECTS[0].spec_version,
                    **STIX_OBJECTS[0].serialized_data,
                }
            ],  # objects
            id="existing object",
        ),
    ],
)
def test_add_objects(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI,
    db_stix_objects,
    api_root_id,
    collection_id,
    objects,
):
    job = taxii2_sqldb_api.add_objects(
        api_root_id=api_root_id,
        collection_id=collection_id,
        objects=objects,
    )
    # Check response entities
    assert job == entities.Job(
        id=job.id,
        api_root_id=api_root_id,
        status="complete",
        request_timestamp=job.request_timestamp,
        completed_timestamp=job.completed_timestamp,
        total_count=len(objects),
        success_count=len(objects),
        failure_count=0,
        pending_count=0,
        details=entities.JobDetails(
            [
                entities.JobDetail(
                    id=job_detail.id,
                    job_id=job.id,
                    stix_id=obj["id"],
                    version=get_object_version(obj),
                    message="",
                    status="success",
                )
                for (job_detail, obj) in zip(job.details.success, objects)
            ],
            [],
            [],
        ),
    )
    assert isinstance(job.request_timestamp, datetime.datetime)
    assert isinstance(job.completed_timestamp, datetime.datetime)
    # Check database state
    db_job = taxii2_sqldb_api.db.session.query(Job).one()
    assert db_job.api_root_id == api_root_id
    assert db_job.status == "complete"
    assert isinstance(db_job.request_timestamp, datetime.datetime)
    assert isinstance(db_job.completed_timestamp, datetime.datetime)
    for obj in objects:
        db_obj = (
            taxii2_sqldb_api.db.session.query(STIXObject)
            .filter(
                STIXObject.id == obj["id"],
                STIXObject.version == get_object_version(obj),
            )
            .one()
        )
        assert db_obj.id == obj["id"]
        assert db_obj.collection_id == collection_id
        assert db_obj.type == obj["type"]
        assert db_obj.spec_version == obj["spec_version"]
        assert isinstance(db_obj.date_added, datetime.datetime)
        assert db_obj.version == get_object_version(obj)
        assert db_obj.serialized_data == {
            key: value
            for (key, value) in obj.items()
            if key not in ["id", "type", "spec_version"]
        }
        db_job_detail = (
            taxii2_sqldb_api.db.session.query(JobDetail)
            .filter(JobDetail.stix_id == obj["id"])
            .one()
        )
        assert db_job_detail.job_id == db_job.id
        assert db_job_detail.stix_id == obj["id"]
        assert db_job_detail.version == get_object_version(obj)
        assert db_job_detail.message == ""
        assert db_job_detail.status == "success"


def test_add_objects_commits_each_write_batch(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    taxii2_sqldb_api.upsert_batch_size = 2
    objects = [
        {
            "type": "indicator",
            "spec_version": "2.1",
            "id": f"indicator--00000000-0000-4000-8000-00000000000{index}",
            "pattern": f"[ipv4-addr:value = '203.0.113.{index}']",
            "pattern_type": "stix",
            "created": "2024-01-01T00:00:00.000Z",
            "modified": "2024-01-01T00:00:00.000Z",
        }
        for index in range(3)
    ]
    session = taxii2_sqldb_api.db.session

    with patch.object(session, "commit", wraps=session.commit) as commit:
        taxii2_sqldb_api.add_objects(
            api_root_id=API_ROOTS[0].id,
            collection_id=COLLECTIONS[5].id,
            objects=objects,
        )

    # Pending job, two object batches, two detail batches, completed job.
    assert commit.call_count == 6


def test_async_queue_upsert_is_durable_and_updates_status(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    obj = {
        "type": "indicator",
        "spec_version": "2.1",
        "id": "indicator--aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        "pattern": "[ipv4-addr:value = '203.0.113.10']",
        "pattern_type": "stix",
        "created": "2024-01-01T00:00:00.000Z",
        "modified": "2024-01-01T00:00:00.000Z",
    }
    taxii2_sqldb_api.configure_async_queue({"enabled": True})

    job = taxii2_sqldb_api.add_objects(
        API_ROOTS[0].id, COLLECTIONS[5].id, [obj]
    )

    assert job.status == "pending"
    assert taxii2_sqldb_api.db.session.query(AsyncQueuePayload).count() == 1
    assert taxii2_sqldb_api.process_next_async_task("test-worker") is True
    stored_job = taxii2_sqldb_api.get_job_and_details(API_ROOTS[0].id, job.id)
    assert stored_job.status == "complete"
    assert stored_job.success_count == 1
    assert taxii2_sqldb_api.db.session.query(STIXObject).filter(
        STIXObject.id == obj["id"]
    ).count() == 1
    assert taxii2_sqldb_api.db.session.query(AsyncQueuePayload).count() == 0
    capacity = taxii2_sqldb_api.db.session.query(AsyncQueueCapacity).get(1)
    assert capacity.queued_bytes == 0


def test_async_queue_defers_opaque_envelope_parsing_and_validation(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    obj = {
        "type": "indicator",
        "spec_version": "2.1",
        "id": "indicator--abababab-abab-4bab-8bab-abababababab",
        "pattern": "[ipv4-addr:value = '203.0.113.20']",
        "pattern_type": "stix",
        "created": "2024-01-01T00:00:00.000Z",
        "modified": "2024-01-01T00:00:00.000Z",
    }
    payload = json.dumps({"objects": [obj]}).encode("utf-8")
    taxii2_sqldb_api.configure_async_queue({"enabled": True})

    job = taxii2_sqldb_api.add_objects(
        API_ROOTS[0].id,
        COLLECTIONS[5].id,
        None,
        payload_bytes=payload,
    )

    assert job.status == "pending"
    assert job.total_count == 0
    assert taxii2_sqldb_api.process_next_async_task("test-worker") is True
    stored_job = taxii2_sqldb_api.get_job_and_details(API_ROOTS[0].id, job.id)
    assert stored_job.status == "complete"
    assert stored_job.total_count == 1
    assert stored_job.success_count == 1


def test_async_queue_reports_invalid_opaque_envelope_as_failure(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    taxii2_sqldb_api.configure_async_queue({"enabled": True})
    job = taxii2_sqldb_api.add_objects(
        API_ROOTS[0].id,
        COLLECTIONS[5].id,
        None,
        payload_bytes=b"not-json",
    )

    assert taxii2_sqldb_api.process_next_async_task("test-worker") is True
    stored_job = taxii2_sqldb_api.get_job_and_details(API_ROOTS[0].id, job.id)
    assert stored_job.status == "complete"
    assert stored_job.total_count == 1
    assert stored_job.failure_count == 1


def test_async_queue_builds_only_the_current_upsert_batch(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    objects = [
        {
            "type": "indicator",
            "spec_version": "2.1",
            "id": f"indicator--eeeeeeee-eeee-4eee-8eee-eeeeeeeeeee{index}",
            "pattern": f"[ipv4-addr:value = '203.0.113.{index}']",
            "pattern_type": "stix",
            "created": "2024-01-01T00:00:00.000Z",
            "modified": "2024-01-01T00:00:00.000Z",
        }
        for index in range(3)
    ]
    taxii2_sqldb_api.upsert_batch_size = 2
    taxii2_sqldb_api.configure_async_queue({"enabled": True})
    taxii2_sqldb_api.add_objects(
        API_ROOTS[0].id, COLLECTIONS[5].id, objects
    )

    with patch.object(
        taxii2_sqldb_api,
        "_insert_stix_rows",
        wraps=taxii2_sqldb_api._insert_stix_rows,
    ) as insert_rows:
        assert taxii2_sqldb_api.process_next_async_task("test-worker") is True

    assert [len(call.args[0]) for call in insert_rows.call_args_list] == [2, 1]


def test_async_queue_preserves_collection_fifo_for_upsert_then_delete(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    obj = {
        "type": "indicator",
        "spec_version": "2.1",
        "id": "indicator--bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        "pattern": "[ipv4-addr:value = '203.0.113.11']",
        "pattern_type": "stix",
        "created": "2024-01-01T00:00:00.000Z",
        "modified": "2024-01-01T00:00:00.000Z",
    }
    taxii2_sqldb_api.configure_async_queue({"enabled": True})
    taxii2_sqldb_api.add_objects(API_ROOTS[0].id, COLLECTIONS[5].id, [obj])
    taxii2_sqldb_api.delete_objects(COLLECTIONS[5].id, [obj["id"]])

    assert taxii2_sqldb_api.process_next_async_task("test-worker") is True
    assert taxii2_sqldb_api.db.session.query(STIXObject).filter(
        STIXObject.id == obj["id"]
    ).count() == 1
    assert taxii2_sqldb_api.process_next_async_task("test-worker") is True
    assert taxii2_sqldb_api.db.session.query(STIXObject).filter(
        STIXObject.id == obj["id"]
    ).count() == 0


def test_async_queue_depth_is_enforced_per_collection(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    taxii2_sqldb_api.configure_async_queue({"enabled": True, "depth": 1})
    obj = {
        "type": "indicator",
        "spec_version": "2.1",
        "id": "indicator--cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        "created": "2024-01-01T00:00:00.000Z",
        "modified": "2024-01-01T00:00:00.000Z",
    }
    taxii2_sqldb_api.add_objects(API_ROOTS[0].id, COLLECTIONS[5].id, [obj])
    with pytest.raises(AsyncQueueFull) as error:
        taxii2_sqldb_api.add_objects(API_ROOTS[0].id, COLLECTIONS[5].id, [obj])
    assert error.value.scope == "collection"
    assert taxii2_sqldb_api.db.session.query(AsyncQueueTask).count() == 1


def test_async_queue_terminal_failure_releases_collection_and_archives_payload(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    taxii2_sqldb_api.configure_async_queue({"enabled": True, "depth": 1})
    invalid = {
        "type": "indicator",
        "spec_version": "2.1",
        "id": "indicator--dddddddd-dddd-4ddd-8ddd-dddddddddddd",
        "modified": "not-a-timestamp",
    }
    failed_job = taxii2_sqldb_api.add_objects(
        API_ROOTS[0].id, COLLECTIONS[5].id, [invalid]
    )

    assert taxii2_sqldb_api.process_next_async_task("test-worker") is True
    status = taxii2_sqldb_api.get_job_and_details(API_ROOTS[0].id, failed_job.id)
    assert status.status == "complete"
    assert status.failure_count == 1
    assert taxii2_sqldb_api.db.session.query(AsyncQueueFailure).count() == 1

    valid = dict(invalid, modified="2024-01-01T00:00:00.000Z")
    next_job = taxii2_sqldb_api.add_objects(
        API_ROOTS[0].id, COLLECTIONS[5].id, [valid]
    )
    assert next_job.status == "pending"


def test_async_queue_retryable_failure_exhausts_existing_attempt_count(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    taxii2_sqldb_api.configure_async_queue(
        {"enabled": True, "max_attempts": 3, "max_retry_delay_seconds": 1}
    )
    obj = {
        "type": "indicator",
        "spec_version": "2.1",
        "id": "indicator--edededed-eded-4ded-8ded-edededededed",
        "modified": "2024-01-01T00:00:00.000Z",
    }
    job = taxii2_sqldb_api.add_objects(
        API_ROOTS[0].id, COLLECTIONS[5].id, [obj]
    )

    for expected_attempt in range(1, 4):
        claimed = taxii2_sqldb_api.claim_async_task("test-worker")
        assert claimed["attempt_count"] == expected_attempt
        taxii2_sqldb_api._retry_async_task(claimed, RuntimeError("temporary"))
        if expected_attempt < 3:
            task = taxii2_sqldb_api.db.session.query(AsyncQueueTask).get(
                claimed["id"]
            )
            assert task.state == "retry"
            task.available_at = datetime.datetime.now(
                datetime.timezone.utc
            ) - datetime.timedelta(seconds=1)
            taxii2_sqldb_api.db.session.commit()

    task = taxii2_sqldb_api.db.session.query(AsyncQueueTask).get(claimed["id"])
    failure = taxii2_sqldb_api.db.session.query(AsyncQueueFailure).one()
    status = taxii2_sqldb_api.get_job_and_details(API_ROOTS[0].id, job.id)
    assert task.state == "failed"
    assert task.attempt_count == 3
    assert failure.attempt_count == 3
    assert "maximum async queue processing attempts (3) exhausted" in failure.error
    assert status.status == "complete"
    assert status.failure_count == 1


def test_async_queue_exhausted_lease_recovery_does_not_start_extra_attempt(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    taxii2_sqldb_api.configure_async_queue({"enabled": True, "max_attempts": 1})
    obj = {
        "type": "indicator",
        "spec_version": "2.1",
        "id": "indicator--cdcdcdcd-cdcd-4dcd-8dcd-cdcdcdcdcdcd",
        "modified": "2024-01-01T00:00:00.000Z",
    }
    job = taxii2_sqldb_api.add_objects(
        API_ROOTS[0].id, COLLECTIONS[5].id, [obj]
    )
    claimed = taxii2_sqldb_api.claim_async_task("crashed-worker")
    task = taxii2_sqldb_api.db.session.query(AsyncQueueTask).get(claimed["id"])
    task.lease_until = datetime.datetime.now(
        datetime.timezone.utc
    ) - datetime.timedelta(seconds=1)
    taxii2_sqldb_api.db.session.commit()

    assert taxii2_sqldb_api.process_next_async_task("recovery-worker") is True

    task = taxii2_sqldb_api.db.session.query(AsyncQueueTask).get(claimed["id"])
    failure = taxii2_sqldb_api.db.session.query(AsyncQueueFailure).one()
    status = taxii2_sqldb_api.get_job_and_details(API_ROOTS[0].id, job.id)
    assert task.state == "failed"
    assert task.attempt_count == 1
    assert failure.attempt_count == 1
    assert "exhausted after lease recovery" in failure.error
    assert status.status == "complete"
    assert status.failure_count == 1


@pytest.mark.parametrize("payload_retained", [True, False])
def test_async_queue_cleanup_deletes_expired_failure_metadata_and_payload(
    payload_retained,
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    taxii2_sqldb_api.configure_async_queue({"enabled": True})
    invalid = {
        "type": "indicator",
        "spec_version": "2.1",
        "id": "indicator--ffffffff-ffff-4fff-8fff-ffffffffffff",
        "modified": "not-a-timestamp",
    }
    taxii2_sqldb_api.add_objects(
        API_ROOTS[0].id, COLLECTIONS[5].id, [invalid]
    )
    assert taxii2_sqldb_api.process_next_async_task("test-worker") is True

    expired_at = datetime.datetime.now(
        datetime.timezone.utc
    ) - datetime.timedelta(days=8)
    taxii2_sqldb_api.db.session.query(AsyncQueueFailure).update(
        {AsyncQueueFailure.failed_at: expired_at},
        synchronize_session=False,
    )
    if not payload_retained:
        taxii2_sqldb_api.db.session.query(AsyncQueueFailure).update(
            {
                AsyncQueueFailure.payload: None,
                AsyncQueueFailure.payload_size: 0,
            },
            synchronize_session=False,
        )
        capacity = taxii2_sqldb_api.db.session.query(AsyncQueueCapacity).get(1)
        capacity.failed_bytes = 0
    taxii2_sqldb_api.db.session.commit()

    result = taxii2_sqldb_api.async_queue_cleanup()

    capacity = taxii2_sqldb_api.db.session.query(AsyncQueueCapacity).get(1)
    assert result["failures"] == 1
    assert taxii2_sqldb_api.db.session.query(AsyncQueueFailure).count() == 0
    assert capacity.failed_bytes == 0


def test_async_queue_cleanup_deletes_at_most_three_records(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, db_collections
):
    completed_at = datetime.datetime.now(
        datetime.timezone.utc
    ) - datetime.timedelta(days=2)
    job_ids = []
    for sequence in range(5):
        job = Job(
            id=uuid4(),
            api_root_id=API_ROOTS[0].id,
            status="complete",
            request_timestamp=completed_at,
            completed_timestamp=completed_at,
            total_count=0,
            success_count=0,
            failure_count=0,
            pending_count=0,
        )
        job_ids.append(job.id)
        taxii2_sqldb_api.db.session.add(job)
        taxii2_sqldb_api.db.session.flush()
        taxii2_sqldb_api.db.session.add(
            AsyncQueueTask(
                id=uuid4(),
                job_id=job.id,
                collection_id=COLLECTIONS[5].id,
                sequence=sequence,
                operation="upsert",
                state="complete",
                payload_size=0,
                record_count=0,
                checkpoint=0,
                affected_count=0,
                attempt_count=1,
                queued_at=completed_at,
                completed_at=completed_at,
                available_at=completed_at,
            )
        )
    taxii2_sqldb_api.db.session.commit()

    result = taxii2_sqldb_api.async_queue_cleanup(limit=3)

    remaining = taxii2_sqldb_api.db.session.query(Job).filter(
        Job.id.in_(job_ids)
    ).count()
    assert result["jobs"] == 3
    assert remaining == 2


def test_add_objects_only_keep_latest_version(taxii2_sqldb_api: Taxii2SQLDatabaseAPI):
    taxii2_sqldb_api.only_keep_latest_version = True
    object_id = "indicator--11111111-1111-4111-8111-111111111111"
    older_object = {
        "type": "indicator",
        "spec_version": "2.1",
        "id": object_id,
        "pattern": "[ipv4-addr:value = '203.0.113.1']",
        "pattern_type": "stix",
        "created": "2024-01-01T00:00:00.000Z",
        "modified": "2024-01-01T00:00:00.000Z",
    }
    newer_object = {
        "type": "indicator",
        "spec_version": "2.1",
        "id": object_id,
        "pattern": "[ipv4-addr:value = '203.0.113.2']",
        "pattern_type": "stix",
        "created": "2024-01-01T00:00:00.000Z",
        "modified": "2024-01-02T00:00:00.000Z",
    }

    taxii2_sqldb_api.add_objects(
        api_root_id=API_ROOTS[0].id,
        collection_id=COLLECTIONS[5].id,
        objects=[older_object],
    )
    taxii2_sqldb_api.add_objects(
        api_root_id=API_ROOTS[0].id,
        collection_id=COLLECTIONS[5].id,
        objects=[newer_object],
    )
    # Replaying an older version must not replace the database-wide latest one.
    taxii2_sqldb_api.add_objects(
        api_root_id=API_ROOTS[0].id,
        collection_id=COLLECTIONS[5].id,
        objects=[older_object],
    )

    db_objects = (
        taxii2_sqldb_api.db.session.query(STIXObject)
        .filter(
            STIXObject.collection_id == COLLECTIONS[5].id,
            STIXObject.id == object_id,
        )
        .all()
    )
    assert len(db_objects) == 1
    assert db_objects[0].version == get_object_version(newer_object)
    assert db_objects[0].serialized_data["pattern"] == newer_object["pattern"]


def test_add_objects_retains_versions_when_latest_only_is_disabled(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI,
):
    taxii2_sqldb_api.only_keep_latest_version = False
    object_id = "indicator--22222222-2222-4222-8222-222222222222"
    older_object = {
        "type": "indicator",
        "spec_version": "2.1",
        "id": object_id,
        "created": "2024-01-01T00:00:00.000Z",
        "modified": "2024-01-01T00:00:00.000Z",
    }
    newer_object = dict(
        older_object,
        modified="2024-01-02T00:00:00.000Z",
    )

    taxii2_sqldb_api.add_objects(
        API_ROOTS[0].id, COLLECTIONS[5].id, [older_object]
    )
    taxii2_sqldb_api.add_objects(
        API_ROOTS[0].id, COLLECTIONS[5].id, [newer_object]
    )

    db_objects = (
        taxii2_sqldb_api.db.session.query(STIXObject)
        .filter(
            STIXObject.collection_id == COLLECTIONS[5].id,
            STIXObject.id == object_id,
        )
        .all()
    )
    assert {obj.version for obj in db_objects} == {
        get_object_version(older_object),
        get_object_version(newer_object),
    }


def test_prune_old_versions_is_inert_when_latest_only_is_disabled(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI,
):
    taxii2_sqldb_api.only_keep_latest_version = False

    with patch.object(taxii2_sqldb_api.db.session, "query") as query:
        deleted = taxii2_sqldb_api._prune_old_versions(
            COLLECTIONS[5].id,
            ["indicator--33333333-3333-4333-8333-333333333333"],
        )

    assert deleted == 0
    query.assert_not_called()


@pytest.mark.parametrize(
    [
        "collection_id",
        "object_id",
        "limit",
        "added_after",
        "next_kwargs",
        "match_version",
        "match_spec_version",
    ],
    [
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_version
            None,  # match_spec_version
            id="default",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            str(uuid4()),  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_version
            None,  # match_spec_version
            id="unknown object",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            NOW,  # added_after
            None,  # next_kwargs
            ["all"],  # match_version
            None,  # match_spec_version
            id="added_after, all",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            NOW,  # added_after
            None,  # next_kwargs
            None,  # match_version
            None,  # match_spec_version
            id="added_after",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            NOW + datetime.timedelta(seconds=3),  # added_after
            None,  # next_kwargs
            None,  # match_version
            None,  # match_spec_version
            id="added_after, no results",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            1,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_version
            None,  # match_spec_version
            id="limit",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            1,  # limit
            None,  # added_after
            None,  # next_kwargs
            ["all"],  # match_version
            None,  # match_spec_version
            id="limit, all",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            2,  # limit
            None,  # added_after
            None,  # next_kwargs
            ["all"],  # match_version
            None,  # match_spec_version
            id="limit exact, all",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            999,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_version
            None,  # match_spec_version
            id="limit high",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            {
                "id": STIX_OBJECTS[0].id,
                "date_added": STIX_OBJECTS[0].date_added,
            },  # next_kwargs
            None,  # match_version
            None,  # match_spec_version
            id="next",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            {
                "id": STIX_OBJECTS[0].id,
                "date_added": STIX_OBJECTS[0].date_added,
            },  # next_kwargs
            ["all"],  # match_version
            None,  # match_spec_version
            id="next, all",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [STIX_OBJECTS[0].version],  # match_version
            None,  # match_spec_version
            id="version [0]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [STIX_OBJECTS[1].version],  # match_version
            None,  # match_spec_version
            id="version [1]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [STIX_OBJECTS[2].version],  # match_version
            None,  # match_spec_version
            id="version [2]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [STIX_OBJECTS[0].version, STIX_OBJECTS[2].version],  # match_version
            None,  # match_spec_version
            id="version [0, 2]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            ["first"],  # match_version
            None,  # match_spec_version
            id="version first",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            ["last"],  # match_version
            None,  # match_spec_version
            id="version last",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            ["all"],  # match_version
            None,  # match_spec_version
            id="version all",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            ["first", "last"],  # match_version
            None,  # match_spec_version
            id="version first, last",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [STIX_OBJECTS[2].version, "last"],  # match_version
            None,  # match_spec_version
            id="version [2], last",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_version
            [STIX_OBJECTS[0].spec_version],  # match_spec_version
            id="spec_version [0]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_version
            [STIX_OBJECTS[2].spec_version],  # match_spec_version
            id="spec_version [2]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_version
            [
                STIX_OBJECTS[0].spec_version,
                STIX_OBJECTS[2].spec_version,
            ],  # match_spec_version
            id="spec_version [0, 2]",
        ),
    ],
)
def test_get_object(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI,
    db_stix_objects,
    collection_id,
    object_id,
    limit,
    added_after,
    next_kwargs,
    match_version,
    match_spec_version,
):
    response = taxii2_sqldb_api.get_object(
        collection_id=collection_id,
        object_id=object_id,
        limit=limit,
        added_after=added_after,
        next_kwargs=next_kwargs,
        match_version=match_version,
        match_spec_version=match_spec_version,
    )
    assert response == GET_OBJECT_MOCK(
        collection_id=collection_id,
        object_id=object_id,
        limit=limit,
        added_after=added_after,
        next_kwargs=next_kwargs,
        match_version=match_version,
        match_spec_version=match_spec_version,
    )


@pytest.mark.parametrize(
    [
        "collection_id",
        "object_id",
        "match_version",
        "match_spec_version",
        "expected_objects",
    ],
    [
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # match_version
            None,  # match_spec_version
            [STIX_OBJECTS[1], STIX_OBJECTS[3], STIX_OBJECTS[4]],  # expected_objects
            id="default",
        ),
        pytest.param(
            COLLECTIONS[4].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # match_version
            None,  # match_spec_version
            STIX_OBJECTS,  # expected_objects
            id="wrong collection",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            [STIX_OBJECTS[0].version],  # match_version
            None,  # match_spec_version
            STIX_OBJECTS[1:],  # expected_objects
            id="version",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # match_version
            [STIX_OBJECTS[0].spec_version],  # match_spec_version
            STIX_OBJECTS[1:],  # expected_objects
            id="version",
        ),
    ],
)
def test_delete_object(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI,
    db_stix_objects,
    collection_id,
    object_id,
    match_version,
    match_spec_version,
    expected_objects,
):
    taxii2_sqldb_api.delete_object(
        collection_id=collection_id,
        object_id=object_id,
        match_version=match_version,
        match_spec_version=match_spec_version,
    )
    # Verify the previous function committed
    taxii2_sqldb_api.db.session.rollback()
    assert set(
        (db_obj.collection_id, db_obj.id, db_obj.version)
        for db_obj in taxii2_sqldb_api.db.session.query(STIXObject).all()
    ) == set((obj.collection_id, obj.id, obj.version) for obj in expected_objects)


def test_delete_objects_in_batch(taxii2_sqldb_api, db_stix_objects):
    taxii2_sqldb_api.delete_batch_size = 1
    session = taxii2_sqldb_api.db.session

    with patch.object(session, "commit", wraps=session.commit) as commit:
        deleted = taxii2_sqldb_api.delete_objects(
            collection_id=COLLECTIONS[5].id,
            object_ids=[STIX_OBJECTS[0].id, STIX_OBJECTS[1].id, STIX_OBJECTS[0].id],
        )

    assert deleted == 3
    assert commit.call_count == 2
    assert (
        taxii2_sqldb_api.db.session.query(STIXObject)
        .filter(STIXObject.collection_id == COLLECTIONS[5].id)
        .count()
        == 0
    )


@pytest.mark.parametrize(
    [
        "collection_id",
        "object_id",
        "limit",
        "added_after",
        "next_kwargs",
        "match_spec_version",
    ],
    [
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_spec_version
            id="default",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            str(uuid4()),  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_spec_version
            id="unknown object",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            NOW,  # added_after
            None,  # next_kwargs
            None,  # match_spec_version
            id="added_after",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            NOW + datetime.timedelta(seconds=3),  # added_after
            None,  # next_kwargs
            None,  # match_spec_version
            id="added_after, no results",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            1,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_spec_version
            id="limit",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            999,  # limit
            None,  # added_after
            None,  # next_kwargs
            None,  # match_spec_version
            id="limit high",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            {
                "id": STIX_OBJECTS[0].id,
                "date_added": STIX_OBJECTS[0].date_added,
            },  # next_kwargs
            None,  # match_spec_version
            id="next",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [STIX_OBJECTS[0].spec_version],  # match_spec_version
            id="spec_version [0]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [STIX_OBJECTS[2].spec_version],  # match_spec_version
            id="spec_version [2]",
        ),
        pytest.param(
            COLLECTIONS[5].id,  # collection_id
            STIX_OBJECTS[0].id,  # object_id
            None,  # limit
            None,  # added_after
            None,  # next_kwargs
            [
                STIX_OBJECTS[0].spec_version,
                STIX_OBJECTS[2].spec_version,
            ],  # match_spec_version
            id="spec_version [0, 2]",
        ),
    ],
)
def test_get_versions(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI,
    db_stix_objects,
    collection_id,
    object_id,
    limit,
    added_after,
    next_kwargs,
    match_spec_version,
):
    response = taxii2_sqldb_api.get_versions(
        collection_id=collection_id,
        object_id=object_id,
        limit=limit,
        added_after=added_after,
        next_kwargs=next_kwargs,
        match_spec_version=match_spec_version,
    )
    assert response == GET_VERSIONS_MOCK(
        collection_id=collection_id,
        object_id=object_id,
        limit=limit,
        added_after=added_after,
        next_kwargs=next_kwargs,
        match_spec_version=match_spec_version,
    )


@pytest.mark.parametrize(
    "stix_id, date_added, next_param",
    [
        pytest.param(
            "indicator--fa641b92-94d7-42dd-aa0e-63cfe1ee148a",
            datetime.datetime(
                2022, 2, 4, 18, 40, 6, 297204, tzinfo=datetime.timezone.utc
            ),
            (
                "MjAyMi0wMi0wNFQxODo0MDowNi4yOTcyMDQrMDA6MDB8aW5kaWNhdG9yLS1mYTY0M"
                "WI5Mi05NGQ3LTQyZGQtYWEwZS02M2NmZTFlZTE0OGE="
            ),
            id="simple",
        ),
    ],
)
def test_next_param(
    taxii2_sqldb_api: Taxii2SQLDatabaseAPI, stix_id, date_added, next_param
):
    assert (
        taxii2_sqldb_api.get_next_param({"id": stix_id, "date_added": date_added})
        == next_param
    )
    assert taxii2_sqldb_api.parse_next_param(next_param) == {
        "id": stix_id,
        "date_added": date_added,
    }
