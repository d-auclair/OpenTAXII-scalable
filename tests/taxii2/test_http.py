import json
import uuid

from opentaxii.taxii2.http import (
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
    assert first == '{"more": false, "objects": ['
    assert consumed == []
    payload = first + "".join(chunks)
    assert consumed == [True]
    assert json.loads(payload) == {
        "more": False,
        "objects": [{"id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"}],
    }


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


def test_make_taxii2_streaming_response_does_not_set_content_length():
    response = make_taxii2_streaming_response(iter(("{", "}")))

    assert response.is_streamed
    assert response.headers["Content-Type"] == "application/taxii+json;version=2.1"
    assert "Content-Length" not in response.headers
    assert b"".join(response.iter_encoded()) == b"{}"
