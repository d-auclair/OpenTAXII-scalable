import functools

import structlog
from flask import Flask, request
from marshmallow.exceptions import ValidationError as MarshmallowValidationError
from werkzeug.exceptions import HTTPException, RequestEntityTooLarge

from .exceptions import InvalidAuthHeader
from .local import context, release_context
from .management import management
from .sqldb_helper import bind_session_scope, unbind_session_scope
from .taxii.exceptions import StatusMessageException
from .taxii.http import HTTP_AUTHORIZATION
from .utils import parse_basic_auth_token

log = structlog.get_logger(__name__)


class _MaxBytesInput:
    """A non-buffering WSGI input wrapper that enforces a byte limit."""

    def __init__(self, stream, limit: int):
        self.stream = stream
        self.limit = max(0, int(limit))
        self.bytes_read = 0

    def _read_size(self, size):
        remaining = self.limit - self.bytes_read
        if remaining < 0:
            raise RequestEntityTooLarge()
        if size is None or size < 0:
            return remaining + 1
        return min(size, remaining + 1)

    def _account(self, data):
        self.bytes_read += len(data)
        if self.bytes_read > self.limit:
            raise RequestEntityTooLarge()
        return data

    def read(self, size=-1):
        return self._account(self.stream.read(self._read_size(size)))

    def read1(self, size=-1):
        read = getattr(self.stream, "read1", self.stream.read)
        return self._account(read(self._read_size(size)))

    def readline(self, size=-1):
        return self._account(self.stream.readline(self._read_size(size)))

    def readlines(self, hint=-1):
        lines = []
        total = 0
        while hint is None or hint <= 0 or total < hint:
            line = self.readline()
            if not line:
                break
            lines.append(line)
            total += len(line)
        return lines

    def readinto(self, buffer):
        data = self.read(len(buffer))
        buffer[: len(data)] = data
        return len(data)

    def readinto1(self, buffer):
        data = self.read1(len(buffer))
        buffer[: len(data)] = data
        return len(data)

    def __iter__(self):
        return self

    def __next__(self):
        line = self.readline()
        if not line:
            raise StopIteration
        return line

    def __getattr__(self, name):
        return getattr(self.stream, name)


class RequestBodyLimitMiddleware:
    """Attach a per-request, non-buffering size limit to the WSGI input."""

    def __init__(self, app, limit_resolver):
        self.app = app
        self.limit_resolver = limit_resolver

    def __call__(self, environ, start_response):
        limit = self.limit_resolver(environ)
        environ["wsgi.input"] = _MaxBytesInput(environ["wsgi.input"], limit)
        return self.app(environ, start_response)


def _request_body_limit(server, environ):
    if environ.get("PATH_INFO", "").startswith("/taxii2/"):
        taxii2_server = server.servers.taxii2
        if taxii2_server is not None:
            return int(taxii2_server.config["max_content_length"])
    return int(server.config["max_content_length"])


def create_app(server):
    """Create Flask application and attach TAXII server
    instance ``server`` to it.

    :param `opentaxii.server.TAXIIServer` server: TAXII server instance

    :return: Flask app
    """

    app = Flask(__name__)
    app.taxii_server = server  # type: ignore[attr-defined]

    server.init_app(app)

    app.wsgi_app = RequestBodyLimitMiddleware(
        app.wsgi_app, functools.partial(_request_body_limit, server)
    )

    app.add_url_rule(
        "/<path:relative_path>",
        "opentaxii_services_view",
        server.handle_request,
        methods=["GET", "POST", "OPTIONS", "DELETE"],
    )

    app.register_blueprint(management, url_prefix="/management")

    app.register_error_handler(500, server.handle_internal_error)
    app.register_error_handler(StatusMessageException, server.handle_status_exception)
    app.register_error_handler(HTTPException, server.handle_http_exception)
    app.register_error_handler(
        MarshmallowValidationError, server.handle_validation_exception
    )
    app.before_request(functools.partial(enforce_content_length_header, server))
    app.before_request(functools.partial(create_context_before_request, server))
    app.teardown_request(cleanup_context)
    return app


def enforce_content_length_header(server):
    """Reject known oversized bodies before authentication or body parsing."""

    if (request.content_length or 0) <= _request_body_limit(server, request.environ):
        return None
    if request.path.startswith("/taxii2/") and server.servers.taxii2 is not None:
        context.taxiiserver = server.servers.taxii2
    raise RequestEntityTooLarge()


def create_context_before_request(server):
    context.db_session_scope_token = bind_session_scope()
    context.account = _authenticate(server, request.headers)
    context.server = server


def cleanup_context(exc):
    _cleanup_db_and_context()
    return None


def _cleanup_db_and_context():
    if getattr(context, "db_cleanup_done", False):
        return
    context.db_cleanup_done = True
    if hasattr(context, "db_session_scope_token"):
        unbind_session_scope(context.db_session_scope_token)
    release_context()


def _authenticate(server, headers):
    try:
        auth_header = headers.get(HTTP_AUTHORIZATION)
        if not auth_header:
            return None

        parts = auth_header.split(" ", 1)

        if len(parts) != 2:
            log.warning("auth.header_invalid", reason="missing_scheme_separator")
            return None

        auth_type, raw_token = parts
        auth_type = auth_type.lower()

        if auth_type == "basic":

            if not server.is_basic_auth_supported():
                server.raise_unauthorized()

            try:
                username, password = parse_basic_auth_token(raw_token)
            except InvalidAuthHeader:
                # Authorization headers contain credentials and must never be
                # copied into logs, even when malformed.
                log.warning("auth.basic_auth.header_invalid")
                return None

            token = server.auth.authenticate(username, password)

        elif auth_type == "bearer":
            token = raw_token
        else:
            server.raise_unauthorized()

        if not token:
            server.raise_unauthorized()

        account = server.auth.get_account(token)

        if not account:
            server.raise_unauthorized()

        return account
    finally:
        server.auth.api.db.session.remove()
