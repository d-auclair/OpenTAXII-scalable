import io
import json

import pytest
from werkzeug.exceptions import RequestEntityTooLarge

from opentaxii.middleware import _MaxBytesInput

HEALTH_PATH = '/management/health'


@pytest.mark.parametrize("https", [True, False])
def test_get_health(client, https):
    base_url = '%s://localhost' % ('https' if https else 'http')

    # Invalid credentials
    response = client.get(HEALTH_PATH, base_url=base_url)
    assert response.status_code == 200

    data = json.loads(response.get_data(as_text=True))
    assert data.get('alive')


def test_request_body_limit_rejects_while_reading():
    stream = io.BytesIO(b"0123456789")
    limited = _MaxBytesInput(stream, 4)

    with pytest.raises(RequestEntityTooLarge):
        limited.read()

    assert stream.tell() == 5


def test_management_request_body_limit(client):
    config = client.application.taxii_server.config
    original_limit = config["max_content_length"]
    config["max_content_length"] = 8
    try:
        response = client.post(
            "/management/auth",
            data='{"username":"larger-than-eight"}',
            content_type="application/json",
        )
    finally:
        config["max_content_length"] = original_limit

    assert response.status_code == 413
