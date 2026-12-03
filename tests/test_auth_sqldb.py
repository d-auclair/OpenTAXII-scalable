import time
from unittest.mock import patch

import jwt
import pytest

from opentaxii.auth.sqldb.api import SQLDatabaseAPI
from opentaxii.auth.sqldb.models import Account


def test_token_ttl_is_measured_in_seconds(app):
    api = app.taxii_server.auth.api
    before = time.time()
    token = api._generate_token("account-id", ttl=2)
    payload = jwt.decode(token, api.secret, algorithms=["HS256"])

    assert 0 < payload["exp"] - before <= 3


def test_invalid_credentials_log_username_but_not_password(app):
    api = app.taxii_server.auth.api
    password = "do-not-log-this-password"

    with patch("opentaxii.auth.sqldb.api.log.warning") as warning:
        assert api.authenticate("missing-user", password) is None

    assert warning.call_args.kwargs["username"] == "missing-user"
    assert password not in repr(warning.call_args)


def test_invalid_bearer_token_is_not_logged(app):
    api = app.taxii_server.auth.api
    token = "do-not-log-this-token"

    with patch("opentaxii.auth.sqldb.api.log.warning") as warning:
        assert api._get_account_id(token) is None

    assert token not in repr(warning.call_args)


def test_insecure_default_signing_secret_logs_error(app):
    current_api = app.taxii_server.auth.api
    db_connection = str(current_api.db.engine.url)

    with patch("opentaxii.auth.sqldb.api.log.error") as error:
        api = SQLDatabaseAPI(db_connection, secret="notVerySecret")
    try:
        error.assert_called_once_with("auth.signing_secret_insecure_default")
    finally:
        api.db.engine.dispose()


def test_missing_signing_secret_logs_error():
    with patch("opentaxii.auth.sqldb.api.log.error") as error:
        with pytest.raises(ValueError):
            SQLDatabaseAPI("not-a-valid-database-url", secret=None)

    error.assert_called_once_with("auth.signing_secret_missing")


def test_account_permissions(app):
    account = Account()

    account.permissions = {
        "taxii1-read": "read",
        "taxii1-modify": "modify",
        "taxii2-both": ["read", "write"],
        "taxii2-read": ["read"],
        "taxii2-write": ["write"],
    }
    assert account.permissions == {
        "taxii1-read": "read",
        "taxii1-modify": "modify",
        "taxii2-both": ["read", "write"],
        "taxii2-read": ["read"],
        "taxii2-write": ["write"],
    }

    with pytest.raises(
        ValueError,
        match=r"Unknown TAXII1 permission 'bad' specified for collection 'taxii1-fail'",
    ):
        account.permissions = {"taxii1-fail": "bad"}

    with pytest.raises(
        ValueError,
        match=r"Unknown TAXII2 permission '\['read', 'bad'\]' specified for collection 'taxii2-fail'",
    ):
        account.permissions = {"taxii2-fail": ["read", "bad"]}
