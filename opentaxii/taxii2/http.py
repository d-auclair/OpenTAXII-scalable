"""Taxii2 http helper functions."""

import json
import time
import uuid
from typing import Callable, Dict, Iterable, Iterator, Optional, Tuple, Union

from flask import Response, make_response

DEFAULT_STREAM_CHUNK_SIZE = 256 * 1024
DEFAULT_STREAM_FLUSH_INTERVAL_SECONDS = 1.0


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


def _buffer_text_chunks(
    chunks: Iterable[str],
    chunk_size: int,
    flush_interval_seconds: float,
    flush_first_chunk: bool = False,
) -> Iterator[str]:
    """Coalesce fragments, flushing by size or elapsed production time."""

    buffer = []
    buffered_size = 0
    last_flush = time.monotonic()
    first_flush_pending = flush_first_chunk
    for chunk in chunks:
        offset = 0
        while offset < len(chunk):
            available = chunk_size - buffered_size
            end = min(len(chunk), offset + available)
            buffer.append(chunk[offset:end])
            buffered_size += end - offset
            offset = end
            flush_due = (
                flush_interval_seconds > 0
                and time.monotonic() - last_flush >= flush_interval_seconds
            )
            if buffered_size == chunk_size or flush_due or first_flush_pending:
                yield "".join(buffer)
                buffer = []
                buffered_size = 0
                first_flush_pending = False
                # Measure production time, not time spent blocked while the
                # downstream server or client consumes the yielded chunk.
                last_flush = time.monotonic()
    if buffer:
        yield "".join(buffer)


def stream_taxii2_object_envelope(
    objects: Iterable[Union[Dict, str]],
    more: bool,
    next_param: Optional[str] = None,
    chunk_size: int = DEFAULT_STREAM_CHUNK_SIZE,
    flush_interval_seconds: float = DEFAULT_STREAM_FLUSH_INTERVAL_SECONDS,
    objects_are_serialized: bool = False,
    pagination: Optional[Callable[[], Tuple[bool, Optional[str]]]] = None,
) -> Iterator[str]:
    """Yield one valid TAXII object envelope without buffering its JSON string.

    Serialized inputs are trusted, complete JSON object texts supplied by a
    persistence backend; ordinary callers remain on the dictionary encoder.
    """

    encoder = UuidJsonEncoder()
    # Yield syntax immediately so proxies receive the response before object
    # serialization begins. Every emitted byte remains part of the JSON body.
    # The objects field comes first so a lazy backend can begin the response
    # before it knows the byte-bounded page's final pagination state.
    yield '{"objects": ['

    def _object_chunks() -> Iterator[str]:
        first = True
        for obj in objects:
            if not first:
                yield ", "
            first = False
            if objects_are_serialized:
                if not isinstance(obj, str):
                    raise TypeError("serialized TAXII stream objects must be strings")
                yield obj
            else:
                if not isinstance(obj, dict):
                    raise TypeError("TAXII stream objects must be dictionaries")
                yield from encoder.iterencode(obj)
        resolved_more, resolved_next = (
            pagination() if pagination is not None else (more, next_param)
        )
        yield '], "more": ' + encoder.encode(bool(resolved_more))
        if resolved_more:
            yield ', "next": '
            yield from encoder.iterencode(resolved_next)
        yield "}"

    yield from _buffer_text_chunks(
        _object_chunks(),
        max(1, int(chunk_size)),
        max(0.0, float(flush_interval_seconds)),
        # The opening syntax is sent separately. Flush the first object as
        # soon as it is available so the following database batch cannot
        # leave a proxy seeing only the 18-byte envelope prefix.
        flush_first_chunk=True,
    )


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
