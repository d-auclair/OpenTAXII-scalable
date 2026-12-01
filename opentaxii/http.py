from .config import ServerConfig
from .gunicorn_config import logconfig_dict
from .middleware import create_app
from .server import TAXIIServer
from .utils import configure_logging

config_obj = ServerConfig()
configure_logging(config_obj.get('logging', {'': 'info'}))

server = TAXIIServer(config_obj)
app = create_app(server)
app.debug = False
