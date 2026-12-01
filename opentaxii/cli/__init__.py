"""CLI application support, loaded lazily so migrations can run first."""

_app = None


def _get_app():
    global _app
    if _app is None:
        from opentaxii.config import ServerConfig
        from opentaxii.middleware import create_app
        from opentaxii.server import TAXIIServer
        from opentaxii.utils import configure_logging

        config = ServerConfig()
        configure_logging(config["logging"], plain=True)
        server = TAXIIServer(config)
        _app = create_app(server)
        _app.debug = True
    return _app


def __getattr__(name):
    if name == "app":
        return _get_app()
    raise AttributeError(name)
