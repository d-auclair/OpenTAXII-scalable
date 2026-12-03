"""Taxii2 http helper functions."""

import json
import uuid
from typing import Dict, Iterable, Iterator, Optional

from flask import Response, make_response


class UuidJsonEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, uuid.UUID):
            return str(obj)
        return super().default(obj)


def make_taxii2_response(
    data, status: Optional[int] = 200, extra_headers: Optional[Dict] = None
) -> Response:
    """Turn input data into valid taxii2 response."""
    if not isinstance(data, str):
        data = json.dumps(data, cls=UuidJsonEncoder)
    response = make_response((data, status))
    response.content_type = "application/taxii+json;version=2.1"
    response.headers.update(extra_headers or {})
    return response


def _buffer_text_chunks(chunks: Iterable[str], chunk_size: int) -> Iterator[str]:
    """Coalesce encoder fragments without constructing the complete document."""

    buffer = []
    buffered_size = 0
    for chunk in chunks:
        offset = 0
        while offset < len(chunk):
            available = chunk_size - buffered_size
            end = min(len(chunk), offset + available)
            buffer.append(chunk[offset:end])
            buffered_size += end - offset
            offset = end
            if buffered_size == chunk_size:
                yield "".join(buffer)
                buffer = []
                buffered_size = 0
    if buffer:
        yield "".join(buffer)


def stream_taxii2_object_envelope(
    objects: Iterable[Dict],
    more: bool,
    next_param: Optional[str] = None,
    chunk_size: int = 64 * 1024,
) -> Iterator[str]:
    """Yield one valid TAXII object envelope without buffering its JSON string."""

    encoder = UuidJsonEncoder()
    # Yield syntax immediately so proxies receive the response before object
    # serialization begins. Every emitted byte remains part of the JSON body.
    yield '{"more": ' + encoder.encode(bool(more)) + ', "objects": ['

    def _object_chunks() -> Iterator[str]:
        first = True
        for obj in objects:
            if not first:
                yield ", "
            first = False
            yield from encoder.iterencode(obj)
        yield "]"
        if more:
            yield ', "next": '
            yield from encoder.iterencode(next_param)
        yield "}"

    yield from _buffer_text_chunks(_object_chunks(), max(1, int(chunk_size)))


def make_taxii2_streaming_response(
    chunks: Iterable[str],
    status: Optional[int] = 200,
    extra_headers: Optional[Dict] = None,
) -> Response:
    """Return an iterable TAXII response suitable for HTTP chunked transfer."""

    response = Response(chunks, status=status)
    response.content_type = "application/taxii+json;version=2.1"
    response.headers.update(extra_headers or {})
    # Preserve incremental delivery through common reverse proxies. These
    # headers do not alter the TAXII representation or add bytes to its body.
    response.headers.setdefault("Cache-Control", "no-transform")
    response.headers.setdefault("X-Accel-Buffering", "no")
    return response
