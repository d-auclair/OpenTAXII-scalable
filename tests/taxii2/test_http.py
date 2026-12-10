import json
import uuid

import pytest

from opentaxii.taxii2.http import (
    _buffer_text_chunks,
    make_taxii2_streaming_response,
    stream_taxii2_object_envelope,
)


def test_stream_taxii2_object_envelope_yields_syntax_before_objects():
    consumed = []

    def objects():
        consumed.append(True)
        yield {"id": uuid.UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")}

    chunks = stream_taxii2_object_envelope(objects(), more=False, chunk_size=8)

    first = next(chunks)
    assert first == '{"objects": ['
    assert consumed == []
    payload = first + "".join(chunks)
    assert consumed == [True]
    assert json.loads(payload) == {
        "more": False,
        "objects": [{"id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"}],
    }


def test_stream_taxii2_object_envelope_flushes_first_object_immediately():
    chunks = stream_taxii2_object_envelope(
        ('{"id": "indicator--one"}', '{"id": "indicator--two"}'),
        more=False,
        objects_are_serialized=True,
    )

    assert next(chunks) == '{"objects": ['
    assert next(chunks) == '{"id": "indicator--one"}'


def test_stream_taxii2_object_envelope_preserves_next_parameter():
    chunks = stream_taxii2_object_envelope(
        ({"id": str(index), "value": "x" * 20} for index in range(2)),
        more=True,
        next_param="next-token",
        chunk_size=16,
    )
    chunks = list(chunks)

    assert len(chunks) > 2
    assert json.loads("".join(chunks)) == {
        "more": True,
        "objects": [
            {"id": "0", "value": "x" * 20},
            {"id": "1", "value": "x" * 20},
        ],
        "next": "next-token",
    }


def test_stream_taxii2_object_envelope_resolves_lazy_pagination_last():
    pagination = {"more": False, "next": None}

    def objects():
        yield {"id": "indicator--one"}
        pagination.update(more=True, next="lazy-next")

    chunks = stream_taxii2_object_envelope(
        objects(),
        more=False,
        pagination=lambda: (pagination["more"], pagination["next"]),
    )
    first = next(chunks)

    assert first == '{"objects": ['
    assert json.loads(first + "".join(chunks)) == {
        "objects": [{"id": "indicator--one"}],
        "more": True,
        "next": "lazy-next",
    }


def test_buffer_text_chunks_flushes_a_slow_small_response(monkeypatch):
    clock = iter((0.0, 0.2, 1.2, 1.2, 1.3))
    monkeypatch.setattr(
        "opentaxii.taxii2.http.time.monotonic", lambda: next(clock)
    )

    chunks = list(
        _buffer_text_chunks(
            ("small", " response", " remainder"),
            chunk_size=256 * 1024,
            flush_interval_seconds=1.0,
        )
    )

    assert chunks == ["small response", " remainder"]


@pytest.mark.parametrize("chunk_size", [1, 17, 256 * 1024])
def test_stream_taxii2_object_envelope_accepts_trusted_serialized_objects(
    chunk_size,
):
    objects = [
        {"id": "indicator--one", "description": 'quoted "value"'},
        {"id": "indicator--two", "description": "unicode \N{SNOWMAN}"},
    ]
    serialized_objects = [json.dumps(obj, ensure_ascii=False) for obj in objects]

    payload = "".join(
        stream_taxii2_object_envelope(
            serialized_objects,
            more=False,
            chunk_size=chunk_size,
            objects_are_serialized=True,
        )
    )

    assert json.loads(payload) == {"more": False, "objects": objects}
    assert '"{\\"id\\"' not in payload


@pytest.mark.parametrize("chunk_size", [1, 2, 7, 64 * 1024])
def test_stream_taxii2_object_envelope_closes_empty_envelope(chunk_size):
    payload = "".join(
        stream_taxii2_object_envelope(iter(()), more=False, chunk_size=chunk_size)
    )

    assert payload == '{"objects": [], "more": false}'
    assert payload.endswith("}")
    assert json.loads(payload) == {"more": False, "objects": []}


@pytest.mark.parametrize("chunk_size", [1, 17, 64 * 1024])
def test_streaming_response_closes_large_json_envelope(chunk_size):
    expected = {
        "more": False,
        "objects": [
            {
                "id": "indicator--large",
                "description": 'quoted "value" and unicode \N{SNOWMAN} ' * 10000,
            }
        ],
    }
    response = make_taxii2_streaming_response(
        stream_taxii2_object_envelope(
            iter(expected["objects"]), more=False, chunk_size=chunk_size
        )
    )

    payload = b"".join(response.iter_encoded())
    assert payload.endswith(b"}")
    assert json.loads(payload) == expected


def test_streaming_response_finishes_envelope_before_close_callback():
    events = []

    def objects():
        yield {"id": "indicator--one"}
        events.append("objects-exhausted")

    response = make_taxii2_streaming_response(
        stream_taxii2_object_envelope(objects(), more=False, chunk_size=1)
    )
    response.call_on_close(lambda: events.append("response-closed"))

    payload = b"".join(response.iter_encoded())
    assert payload.endswith(b"}")
    assert json.loads(payload)["objects"] == [{"id": "indicator--one"}]
    assert events == ["objects-exhausted"]

    response.close()
    assert events == ["objects-exhausted", "response-closed"]


def test_make_taxii2_streaming_response_does_not_set_content_length():
    response = make_taxii2_streaming_response(iter(("{", "}")))

    assert response.is_streamed
    assert response.headers["Content-Type"] == "application/taxii+json;version=2.1"
    assert response.headers["Cache-Control"] == "no-transform"
    assert response.headers["X-Accel-Buffering"] == "no"
    assert "Content-Length" not in response.headers
    assert b"".join(response.iter_encoded()) == b"{}"
