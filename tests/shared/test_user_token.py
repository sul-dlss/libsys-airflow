from unittest.mock import patch

import pytest

from libsys_airflow.plugins.shared.folio_client import UserTokenUnusable
from libsys_airflow.plugins.shared.user_token import (
    discard_user_token,
    folio_token_from_params,
    read_user_token,
    store_user_token,
)


@patch("airflow.models.Variable.set")
def test_store_returns_a_key_airflow_will_mask(mock_set):
    key = store_user_token("a-keycloak-access-token")

    # "token" in the key is what makes Airflow hide the value in the UI.
    assert "token" in key
    assert mock_set.call_args[0][0] == key
    assert mock_set.call_args[0][1] == "a-keycloak-access-token"


@patch("airflow.models.Variable.set")
def test_keys_are_not_guessable(mock_set):
    assert store_user_token("a-token") != store_user_token("a-token")


@patch("airflow.sdk.Variable.get")
def test_read_a_discarded_token(mock_get):
    """A cleared run finds nothing, which the DAG reports rather than working around."""
    mock_get.return_value = None

    assert read_user_token("folio_user_token_gone") is None


@patch("airflow.sdk.Variable.delete")
def test_discard(mock_delete):
    discard_user_token("folio_user_token_abc123")

    mock_delete.assert_called_once_with("folio_user_token_abc123")


def test_folio_token_from_params():
    with patch(
        "libsys_airflow.plugins.shared.user_token.read_user_token",
        return_value="a-keycloak-access-token",
    ):
        token = folio_token_from_params(
            {"folio_token_key": "folio_user_token_abc"}, "Bulk Check-in"
        )

    assert token == "a-keycloak-access-token"


def test_folio_token_from_params_without_a_key():
    """A run triggered some other way than from the plugin app."""
    with pytest.raises(
        UserTokenUnusable, match="trigger it from the Bulk Check-in app"
    ):
        folio_token_from_params({}, "Bulk Check-in")


def test_folio_token_from_params_after_discard():
    """A cleared run, whose token went when the first attempt ended."""
    with patch(
        "libsys_airflow.plugins.shared.user_token.read_user_token", return_value=None
    ):
        with pytest.raises(UserTokenUnusable, match="is gone"):
            folio_token_from_params(
                {"folio_token_key": "folio_user_token_abc"}, "Bulk Check-in"
            )
