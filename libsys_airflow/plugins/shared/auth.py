"""
Authorization for the FastAPI plugin apps.

Airflow applies no access control to the ``fastapi_apps`` it mounts, so every plugin
route is open to anyone who knows its URL until an app guards itself. Hiding an app from
the nav is not a substitute: ``GET /api/v2/plugins`` gates the whole plugins menu on a
single ``AccessView.PLUGINS`` check and never consults the individual apps.

Apply it once per app rather than per route, so a route added later cannot forget it::

    from libsys_airflow.plugins.shared.auth import require_view_access

    app = FastAPI(
        openapi_url=None,
        dependencies=[Depends(require_view_access("Boundwith CSV Upload"))],
    )

Each app also needs ``openapi_url=None`` to prevent the next plugin from reintroducing an
anonymously readable map of its own routes and from assuming the app-level dependency
covers every possible route.

The view name is only a label, matched to the plugin's ``external_views`` entry by
convention. No auth manager can act on it: Keycloak pushes it as a ``resource_id`` claim
that no policy type can read, and ``SimpleAuthManager`` ignores it. So this establishes
that the caller is a signed-in user holding an Airflow role, not which plugins they may
use.
"""

import logging

from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated, TYPE_CHECKING, cast

from airflow.api_fastapi.app import get_auth_manager, get_cookie_path
from airflow.api_fastapi.auth.managers.models.base_user import BaseUser
from airflow.api_fastapi.core_api.security import get_user
from airflow.configuration import conf
from airflow.exceptions import AirflowException
from airflow.providers.keycloak.auth_manager.constants import (
    COOKIE_NAME_ACCESS_TOKEN,
    COOKIE_NAME_REFRESH_TOKEN,
)
from fastapi import Depends, HTTPException, Request, Response, status

if TYPE_CHECKING:
    # Only a Literal when type checking; at runtime the name is bound to an enum, so
    # importing it for real would annotate these with the wrong thing.
    from airflow.api_fastapi.auth.managers.base_auth_manager import ResourceMethod

    # Only named in a cast.
    from airflow.providers.keycloak.auth_manager.user import KeycloakAuthManagerUser

logger = logging.getLogger(__name__)

# Airflow's ResourceMethod values that an HTTP verb can map onto. Anything unexpected is
# treated as POST: of the methods a plugin route might use it is the least permissive
# thing to demand, so an unknown verb cannot accidentally be checked as a read.
_METHODS: "dict[str, ResourceMethod]" = {
    "GET": "GET",
    "HEAD": "GET",
    "OPTIONS": "GET",
    "PUT": "PUT",
    "DELETE": "DELETE",
}

# Airflow's own GetUserDep promises a user, but KeycloakAuthManager.get_user_from_token
# returns None for a browser whose Keycloak access token has expired and whose refresh
# token Keycloak no longer accepts, and neither resolve_user_from_token nor get_user turns
# that into a 401. Declaring the None keeps it from reaching the auth manager, which
# dereferences it and answers a 500.
MaybeUserDep = Annotated[BaseUser | None, Depends(get_user)]


def resource_method(request: Request) -> "ResourceMethod":
    return _METHODS.get(request.method.upper(), "POST")


def session_expired(user: BaseUser) -> bool:
    """
    Whether Keycloak has stopped recognising the session behind ``user``.

    ``is_authorized_custom_view`` answers ``False`` both for a user Keycloak declined and
    for one whose session it has forgotten, and the two need opposite handling: a denial
    is final, a forgotten session should send the user back through login. RFC 7662
    introspection separates them, reporting ``active`` false for a token that is expired,
    revoked, or belongs to a logged out session.

    ``False`` whenever the question cannot be answered -- a different auth manager, a user
    carrying no Keycloak token, an unreachable Keycloak -- so the caller falls back to the
    403 that every one of these cases used to produce.
    """
    manager = get_auth_manager()
    access_token = getattr(user, "access_token", None)
    if not access_token or not hasattr(manager, "get_keycloak_client"):
        return False
    try:
        return not manager.get_keycloak_client().introspect(access_token).get("active")
    except Exception:
        logger.warning("Could not introspect the Keycloak token", exc_info=True)
        return False


def require_view_access(view_name: str) -> Callable[[Request, BaseUser | None], None]:
    """
    FastAPI dependency rejecting requests from users without access to ``view_name``.

    Unauthenticated requests fail with a 401, which ``install_login_redirect`` turns into
    a trip through Keycloak that reissues the cookies; authenticated but unauthorized ones
    fail with a 403. A caller Keycloak has forgotten reaches the auth manager looking
    unauthorized, so that verdict is checked against ``session_expired`` before it is
    reported as one, and answered with the 401 instead.

    A caller whose session Keycloak has ended outright, as refresh token reuse detection
    does, gets a 400 from Keycloak instead, which the provider raises as an
    ``AirflowException``. That is checked against ``session_expired`` too, rather than
    left to surface as a 500 until the dead access token expires.
    """

    def inner(request: Request, user: MaybeUserDep) -> None:
        if user is None:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Not authenticated")
        try:
            authorized = get_auth_manager().is_authorized_custom_view(
                method=resource_method(request),
                resource_name=view_name,
                user=user,
            )
        except AirflowException:
            if session_expired(user):
                raise HTTPException(
                    status.HTTP_401_UNAUTHORIZED, "Not authenticated"
                ) from None
            raise
        if authorized:
            return
        if session_expired(user):
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Not authenticated")
        raise HTTPException(status.HTTP_403_FORBIDDEN, "Forbidden")

    return inner


def current_access_token(user: BaseUser) -> str | None:
    """
    The signed-in user's Keycloak access token, for acting as them in FOLIO.

    ``KeycloakAuthManagerUser`` carries one; ``SimpleAuthManager``'s user does not, so
    this is ``None`` under local development. Returning it rather than raising keeps the
    apps usable there — a DAG that would act in FOLIO is where a missing token has to be
    fatal, since that is where the misattribution would happen.
    """
    return getattr(user, "access_token", None)


@dataclass(frozen=True)
class FreshToken:
    """
    A full-lifetime access token for a DAG run, and the rotated refresh token, if any,
    that the browser must now hold in place of its own.
    """

    access_token: str
    rotated_refresh_token: str | None = None

    def keep_in_browser(self, request: Request, response: Response) -> Response:
        """
        Write a rotated pair into the cookies the Keycloak provider reads, with the
        attributes ``KeycloakJWTMiddleware`` gives them, so they replace the old pair.
        Call it on whatever response goes back once the token has been minted.
        """
        if self.rotated_refresh_token:
            secure = request.base_url.scheme == "https" or bool(
                conf.get("api", "ssl_cert", fallback="")
            )
            for name, value in (
                (COOKIE_NAME_ACCESS_TOKEN, self.access_token),
                (COOKIE_NAME_REFRESH_TOKEN, self.rotated_refresh_token),
            ):
                response.set_cookie(
                    name,
                    value,
                    path=get_cookie_path(),
                    secure=secure,
                    samesite="lax",
                    httponly=True,
                )
        return response


def fresh_access_token(request: Request, user: BaseUser) -> FreshToken | None:
    """
    A newly minted access token for ``user``, for handing to a DAG run.

    The session's own token was minted at login and may have minutes left, too few for a
    run to finish on. Keycloak exchanges the user's refresh token for a full-lifetime one,
    through the ``airflow-sso`` client that issued it — mod-login-keycloak's
    ``/authn/refresh`` cannot, since it redeems with FOLIO's own client.

    The realm revokes a refresh token once it is used (FOLIO requires Max Reuse 0), and
    treats reuse of a revoked one as theft, ending the client session. So the rotated
    pair has to reach the browser: the caller passes the response to
    ``FreshToken.keep_in_browser``.

    ``None`` when there is nothing to refresh (``SimpleAuthManager``) or Keycloak refuses
    (the SSO session has ended); the caller sends the user to sign in again.
    """
    manager = get_auth_manager()
    if not getattr(user, "refresh_token", None) or not hasattr(
        manager, "refresh_tokens"
    ):
        return None
    # Only KeycloakAuthManagerUser carries a refresh token.
    keycloak_user = cast("KeycloakAuthManagerUser", user)

    if keycloak_user.access_token != request.cookies.get(COOKIE_NAME_ACCESS_TOKEN):
        # KeycloakJWTMiddleware refreshed on this request, so the token is already a
        # full-lifetime one, and the middleware writes its own pair to the cookies after
        # this response. Refreshing again would revoke the refresh token it writes.
        return FreshToken(keycloak_user.access_token)

    try:
        tokens = manager.refresh_tokens(user=keycloak_user) or {}
    except Exception:
        logger.warning("Could not refresh the Keycloak token", exc_info=True)
        return None
    access_token = tokens.get("access_token")
    if not access_token:
        return None

    keycloak_user.access_token = access_token
    if refresh_token := tokens.get("refresh_token"):
        keycloak_user.refresh_token = refresh_token
    return FreshToken(access_token, refresh_token)
