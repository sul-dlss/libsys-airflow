"""
Passes the signed-in user's FOLIO token to a DAG run out of band.

The token cannot travel in the run conf: the `User` role has GET and LIST on `Dag`, so
every signed-in user could read anyone else's live token from the run details. A Variable
is readable only by `Op` and above, encrypted at rest, and the `token` in its key makes
Airflow mask it in the UI. The run conf carries just the key.
"""

import uuid

_PREFIX = "folio_user_token_"


def store_user_token(token: str) -> str:
    """Stash ``token``, returning the key to put in the run conf. Called by a plugin app."""
    # Not airflow.sdk's Variable, whose set() talks to the task supervisor that only
    # exists in a worker. Plugin apps run in the API server, which has the database.
    from airflow.models import Variable

    key = f"{_PREFIX}{uuid.uuid4().hex}"
    Variable.set(key, token, description="Short-lived FOLIO token for one DAG run.")
    return key


def read_user_token(key: str) -> str | None:
    """The stashed token, or None if it is gone. Called from a task."""
    from airflow.sdk import Variable

    return Variable.get(key, default=None)


def folio_token_from_params(params: dict, app_name: str) -> str:
    """
    The run's stashed token, called from a task. Raises ``UserTokenUnusable`` naming
    ``app_name``, the plugin app to trigger a new run from, when there is none.
    """
    from libsys_airflow.plugins.shared.folio_client import UserTokenUnusable

    key = params.get("folio_token_key")
    if not key:
        raise UserTokenUnusable(
            "No FOLIO token for this run. The DAG acts in FOLIO as the user who "
            f"triggered it, so trigger it from the {app_name} app."
        )

    token = read_user_token(key)
    if not token:
        # Discarded once the run ended. Clearing cannot mint another: a task has no
        # session, and a username alone cannot be exchanged for a token.
        raise UserTokenUnusable(
            "The FOLIO token for this run is gone. Clearing a finished run cannot get "
            f"another, so trigger a new run from the {app_name} app."
        )
    return token


def discard_user_token(key: str) -> None:
    """Called from a task once the run no longer needs to act as the user."""
    from airflow.sdk import Variable

    Variable.delete(key)
