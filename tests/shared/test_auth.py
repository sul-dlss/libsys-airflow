import pytest

from airflow.api_fastapi.app import get_cookie_path
from airflow.api_fastapi.auth.managers.simple.user import SimpleAuthManagerUser
from airflow.api_fastapi.core_api.security import get_user
from airflow.exceptions import AirflowException
from airflow.providers.keycloak.auth_manager.constants import (
    COOKIE_NAME_ACCESS_TOKEN,
    COOKIE_NAME_REFRESH_TOKEN,
)
from fastapi import Depends, FastAPI, Request, Response
from fastapi.testclient import TestClient

from libsys_airflow.plugins.shared.auth import (
    FreshToken,
    current_access_token,
    fresh_access_token,
    require_view_access,
    resource_method,
    session_expired,
)


# Named to dodge S107; S105 is ignored for tests.
FAKE_ACCESS_TOKEN = "a.keycloak.jwt"


class KeycloakUser:
    """A stand-in for KeycloakAuthManagerUser, which carries the Keycloak access JWT."""

    def __init__(
        self, access_token: str = FAKE_ACCESS_TOKEN, refresh_token: str | None = None
    ):
        self.access_token = access_token
        self.refresh_token = refresh_token

    def get_id(self) -> str:
        return "testuser"


def keycloak_manager(mocker, active: bool):
    """An auth manager whose Keycloak reports the access token active or otherwise."""
    manager = mocker.MagicMock()
    client = manager.get_keycloak_client.return_value
    client.introspect.return_value = {"active": active}
    return manager


@pytest.fixture
def app():
    """A stand-in for a plugin app, guarded the way the real ones are."""
    application = FastAPI(dependencies=[Depends(require_view_access("Test View"))])

    @application.get("/")
    def home():
        return {"ok": True}

    @application.post("/create")
    def create():
        return {"created": True}

    return application


def authenticate_as(app, role):
    app.dependency_overrides[get_user] = lambda: SimpleAuthManagerUser(
        username="testuser", role=role
    )


@pytest.mark.parametrize(
    "http_method, expected",
    [
        ("GET", "GET"),
        ("HEAD", "GET"),
        ("OPTIONS", "GET"),
        ("PUT", "PUT"),
        ("DELETE", "DELETE"),
        ("POST", "POST"),
        ("PATCH", "POST"),
    ],
)
def test_resource_method(http_method, expected):
    request = Request({"type": "http", "method": http_method, "headers": []})
    assert resource_method(request) == expected


def test_unauthenticated_request_is_rejected(app):
    """No session at all, which is the case the dependency exists to cover."""
    response = TestClient(app).get("/")

    assert response.status_code == 401


def test_unauthenticated_post_is_rejected(app):
    response = TestClient(app).post("/create")

    assert response.status_code == 401


def test_authorized_user_is_allowed(app):
    authenticate_as(app, "admin")

    response = TestClient(app).get("/")

    assert response.status_code == 200
    assert response.json() == {"ok": True}


def test_user_without_keycloak_tokens_is_rejected(app):
    """
    KeycloakAuthManager.get_user_from_token returns None, rather than raising, for a
    browser whose Keycloak access token has expired and whose refresh token Keycloak no
    longer accepts. A 401 sends them back through login; passing the None on reached the
    auth manager as an AttributeError and a 500.
    """
    app.dependency_overrides[get_user] = lambda: None

    response = TestClient(app).get("/")

    assert response.status_code == 401
    assert response.json()["detail"] == "Not authenticated"


def test_unauthorized_user_is_forbidden(app):
    """A signed-in user the auth manager declines: 403 rather than 401."""
    authenticate_as(app, None)

    response = TestClient(app).get("/")

    assert response.status_code == 403
    assert response.json()["detail"] == "Forbidden"


def test_forgotten_session_is_rejected_as_unauthenticated(app, mocker):
    """
    Keycloak declines a user whose session it has forgotten exactly as it declines one
    who lacks the permission. Introspection tells them apart, and a forgotten session
    earns the 401 that sends the user back through login rather than a dead end 403.
    """
    manager = keycloak_manager(mocker, active=False)
    manager.is_authorized_custom_view.return_value = False
    mocker.patch(
        "libsys_airflow.plugins.shared.auth.get_auth_manager", return_value=manager
    )
    app.dependency_overrides[get_user] = lambda: KeycloakUser()

    response = TestClient(app).get("/")

    assert response.status_code == 401


def test_live_session_without_permission_stays_forbidden(app, mocker):
    """The denial Keycloak meant: redirecting to login would loop without changing it."""
    manager = keycloak_manager(mocker, active=True)
    manager.is_authorized_custom_view.return_value = False
    mocker.patch(
        "libsys_airflow.plugins.shared.auth.get_auth_manager", return_value=manager
    )
    app.dependency_overrides[get_user] = lambda: KeycloakUser()

    response = TestClient(app).get("/")

    assert response.status_code == 403


def test_session_keycloak_has_ended_is_rejected_as_unauthenticated(app, mocker):
    """
    A token from a session Keycloak has ended, as refresh token reuse detection does,
    gets a 400 that the provider raises. That earns the 401 that sends the user back
    through login, not a 500 until the dead token expires.
    """
    manager = keycloak_manager(mocker, active=False)
    manager.is_authorized_custom_view.side_effect = AirflowException(
        "Request not recognized by Keycloak. invalid_grant. Invalid bearer token"
    )
    mocker.patch(
        "libsys_airflow.plugins.shared.auth.get_auth_manager", return_value=manager
    )
    app.dependency_overrides[get_user] = lambda: KeycloakUser()

    response = TestClient(app).get("/")

    assert response.status_code == 401


def test_keycloak_error_with_a_live_session_is_not_hidden(app, mocker):
    manager = keycloak_manager(mocker, active=True)
    manager.is_authorized_custom_view.side_effect = AirflowException("Unexpected")
    mocker.patch(
        "libsys_airflow.plugins.shared.auth.get_auth_manager", return_value=manager
    )
    app.dependency_overrides[get_user] = lambda: KeycloakUser()

    with pytest.raises(AirflowException):
        TestClient(app).get("/")


def test_session_expired_is_false_when_keycloak_cannot_be_reached(mocker):
    """An unreachable Keycloak must not turn a 403 into a login loop, or into a 500."""
    manager = keycloak_manager(mocker, active=False)
    manager.get_keycloak_client.side_effect = OSError("connection refused")
    mocker.patch(
        "libsys_airflow.plugins.shared.auth.get_auth_manager", return_value=manager
    )

    assert session_expired(KeycloakUser()) is False


def test_session_expired_is_false_under_a_non_keycloak_auth_manager(mocker):
    """An auth manager with no Keycloak to ask, which is what SimpleAuthManager is."""
    mocker.patch(
        "libsys_airflow.plugins.shared.auth.get_auth_manager", return_value=object()
    )

    assert session_expired(KeycloakUser()) is False


def test_session_expired_is_false_for_a_user_with_no_keycloak_token(mocker):
    mocker.patch(
        "libsys_airflow.plugins.shared.auth.get_auth_manager",
        return_value=keycloak_manager(mocker, active=False),
    )

    assert session_expired(SimpleAuthManagerUser(username="x", role="admin")) is False


def test_view_name_is_passed_to_the_auth_manager(app, mocker):
    """
    SimpleAuthManager ignores the view name, so assert on the call rather than the
    outcome. Under Keycloak this name is what a per-view policy keys off.
    """
    authenticate_as(app, "admin")
    manager = mocker.MagicMock()
    manager.is_authorized_custom_view.return_value = True
    mocker.patch(
        "libsys_airflow.plugins.shared.auth.get_auth_manager", return_value=manager
    )

    TestClient(app).post("/create")

    assert manager.is_authorized_custom_view.call_args.kwargs["resource_name"] == (
        "Test View"
    )
    assert manager.is_authorized_custom_view.call_args.kwargs["method"] == "POST"


def test_current_access_token_without_one():
    """SimpleAuthManager's user carries no Keycloak token, and that is not an error."""
    user = SimpleAuthManagerUser(username="testuser", role="admin")

    assert current_access_token(user) is None


def test_current_access_token_returns_the_users_token():
    assert current_access_token(KeycloakUser()) == FAKE_ACCESS_TOKEN


def browser_request(access_token: str | None = FAKE_ACCESS_TOKEN) -> Request:
    """A request from a browser holding ``access_token`` in the provider's cookie."""
    cookie = f"{COOKIE_NAME_ACCESS_TOKEN}={access_token}" if access_token else ""
    return Request(
        {
            "type": "http",
            "scheme": "https",
            "server": ("airflow.example.edu", 443),
            "path": "/bulk_checkin/checkin",
            "root_path": "",
            "query_string": b"",
            "headers": [(b"cookie", cookie.encode())] if cookie else [],
        }
    )


def refreshing_manager(mocker, tokens):
    manager = mocker.MagicMock()
    manager.refresh_tokens.return_value = tokens
    mocker.patch(
        "libsys_airflow.plugins.shared.auth.get_auth_manager", return_value=manager
    )
    return manager


ROTATED = {"access_token": "a.fresh.jwt", "refresh_token": "a.new.refresh.jwt"}


def test_fresh_access_token_is_a_new_one(mocker):
    manager = refreshing_manager(mocker, ROTATED)
    user = KeycloakUser(refresh_token="a.refresh.jwt")

    fresh = fresh_access_token(browser_request(), user)

    assert fresh.access_token == "a.fresh.jwt"
    manager.refresh_tokens.assert_called_once_with(user=user)


def test_fresh_access_token_carries_the_rotated_session(mocker):
    """
    Keycloak revokes the refresh token it just redeemed, so the old one must not be
    presented again: the user and the browser both take the new pair.
    """
    refreshing_manager(mocker, ROTATED)
    user = KeycloakUser(refresh_token="a.refresh.jwt")

    fresh = fresh_access_token(browser_request(), user)

    assert fresh.rotated_refresh_token == "a.new.refresh.jwt"
    assert user.access_token == "a.fresh.jwt"
    assert user.refresh_token == "a.new.refresh.jwt"


def test_rotated_tokens_are_written_to_the_browser():
    """Named, scoped and flagged as KeycloakJWTMiddleware writes them, so they replace."""
    response = Response()

    FreshToken("a.fresh.jwt", "a.new.refresh.jwt").keep_in_browser(
        browser_request(), response
    )

    cookies = {
        line.split("=", 1)[0]: line for line in response.headers.getlist("set-cookie")
    }
    assert set(cookies) == {COOKIE_NAME_ACCESS_TOKEN, COOKIE_NAME_REFRESH_TOKEN}
    assert cookies[COOKIE_NAME_ACCESS_TOKEN].startswith("_access_token=a.fresh.jwt;")
    assert cookies[COOKIE_NAME_REFRESH_TOKEN].startswith(
        "_refresh_token=a.new.refresh.jwt;"
    )
    for line in cookies.values():
        assert f"Path={get_cookie_path()}" in line
        assert "HttpOnly" in line
        assert "SameSite=lax" in line
        assert "Secure" in line


def test_nothing_is_written_without_a_rotation():
    response = Response()

    FreshToken("a.fresh.jwt").keep_in_browser(browser_request(), response)

    assert "set-cookie" not in response.headers


def test_no_second_refresh_after_the_middleware_refreshed(mocker):
    """
    KeycloakJWTMiddleware already swapped in a new pair on this request and writes it to
    the cookies after the response. Refreshing again would revoke the refresh token it
    writes, so its full-lifetime access token is used as it is.
    """
    manager = refreshing_manager(mocker, ROTATED)
    user = KeycloakUser(access_token="a.middleware.jwt", refresh_token="a.refresh.jwt")

    fresh = fresh_access_token(browser_request(FAKE_ACCESS_TOKEN), user)

    assert fresh == FreshToken("a.middleware.jwt")
    manager.refresh_tokens.assert_not_called()


def test_fresh_access_token_when_keycloak_refuses(mocker):
    """An ended SSO session; the provider raises on newer Airflow."""
    manager = refreshing_manager(mocker, None)
    manager.refresh_tokens.side_effect = Exception("Session not active")
    user = KeycloakUser(refresh_token="a.refresh.jwt")

    assert fresh_access_token(browser_request(), user) is None


def test_fresh_access_token_when_the_provider_returns_nothing(mocker):
    """The same refusal on older Airflow, where the provider returns {}."""
    refreshing_manager(mocker, {})
    user = KeycloakUser(refresh_token="a.refresh.jwt")

    assert fresh_access_token(browser_request(), user) is None


def test_fresh_access_token_under_simple_auth_manager(mocker):
    mocker.patch(
        "libsys_airflow.plugins.shared.auth.get_auth_manager", return_value=object()
    )
    user = SimpleAuthManagerUser(username="x", role="admin")

    assert fresh_access_token(browser_request(None), user) is None
