import os
from contextvars import ContextVar
from threading import get_ident

from sqlalchemy import engine, event, exc, orm
from sqlalchemy.orm.exc import UnmappedClassError


_session_scope_id: ContextVar[object | None] = ContextVar(
    "opentaxii_session_scope_id", default=None
)


def get_session_scope_id():
    scope_id = _session_scope_id.get()
    if scope_id is not None:
        return scope_id
    return get_ident()


def bind_session_scope(scope_id=None):
    if scope_id is None:
        scope_id = object()
    return _session_scope_id.set(scope_id)


def unbind_session_scope(token):
    _session_scope_id.reset(token)


class _QueryProperty:
    def __init__(self, sa):
        self.sa = sa

    def __get__(self, obj, type):
        try:
            mapper = orm.class_mapper(type)
            if mapper:
                return type.query_class(mapper, session=self.sa.session())
        except UnmappedClassError:
            return None


class SQLAlchemyDB:
    '''
    Simple SQLAlchemy helper inspired by Flask-SQLAlchemy code.

    Allows the code to use a session bind to Flask context.
    '''

    def __init__(self, db_connection, base_model, session_options=None, **kwargs):
        self.engine = engine.create_engine(db_connection, **kwargs)
        self._guard_connections_across_forks()
        self.Query = orm.Query
        self.session_options = session_options
        self.Model = self.extend_base_model(base_model)
        self._session = None

    def _guard_connections_across_forks(self):
        """Discard pooled sockets inherited from another process."""

        @event.listens_for(self.engine, "connect")
        def _record_connection_pid(dbapi_connection, connection_record):
            del dbapi_connection
            connection_record.info["pid"] = os.getpid()

        @event.listens_for(self.engine, "checkout")
        def _reject_inherited_connection(
            dbapi_connection, connection_record, connection_proxy
        ):
            pid = os.getpid()
            if connection_record.info.get("pid") == pid:
                return
            # Detach without closing the inherited file descriptor: another
            # process may still legitimately own its copy of this socket.
            connection_record.dbapi_connection = None
            connection_proxy.dbapi_connection = None
            raise exc.DisconnectionError(
                "database connection belongs to process "
                f"{connection_record.info.get('pid')}; checked out in {pid}"
            )

    def extend_base_model(self, base):
        if not getattr(base, 'query_class', None):
            base.query_class = self.Query

        base.query = _QueryProperty(self)
        return base

    @property
    def session(self):
        if self._session is None:
            self._session = self.create_scoped_session(self.session_options)
        return self._session

    @property
    def metadata(self):
        return self.Model.metadata

    def create_scoped_session(self, options=None):

        options = options or {}

        options.setdefault('query_cls', self.Query)

        return orm.scoped_session(
            self.create_session(options), scopefunc=get_session_scope_id
        )

    def create_session(self, options):
        kwargs = {
            "bind": self.engine,
            **options,
        }
        return orm.sessionmaker(**kwargs)

    def create_all_tables(self):
        self.metadata.create_all(bind=self.engine)

    def init_app(self, app):
        @app.teardown_appcontext
        def shutdown_session(response_or_exc):
            self.session.remove()
            return response_or_exc
