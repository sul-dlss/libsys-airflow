import json

from io import BytesIO

import pytest

from auth_helpers import authenticated_app_fixture  # noqa
from csrf_helpers import csrf_test_client  # noqa

from libsys_airflow.plugins.bulk_checkin import bulk_checkin_view
from libsys_airflow.plugins.bulk_checkin.bulk_checkin_view import (
    ProfileUnavailable,
    app,
    folio_profile,
)
from libsys_airflow.plugins.folio.circulation import bulk_checkin
from libsys_airflow.plugins.folio.circulation.bulk_checkin import write_meta
from libsys_airflow.plugins.shared.auth import FreshToken
from libsys_airflow.plugins.shared.login_redirect import NEXT_COOKIE_NAME

VIEW = bulk_checkin_view.__name__

authenticated = authenticated_app_fixture(app)
client = csrf_test_client(app)

RUN_ID = "manual__2026-12-04T22:30:09.266+00:00"
GREEN = {"id": "sp-green", "name": "Green Circulation Desk"}
LAW = {"id": "sp-law", "name": "Law Circulation Desk"}
PROFILE = {
    "name": "Jo Staff",
    "email": "jstaff@example.edu",
    "service_points": [GREEN, LAW],
    "default_service_point_id": "sp-law",
}
REPORT_EMAILS = ["circ@example.edu", "access@example.edu"]


@pytest.fixture(autouse=True)
def reports_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(bulk_checkin, "REPORTS_DIR", tmp_path)
    return tmp_path


@pytest.fixture(autouse=True)
def profile(mocker):
    return mocker.patch(f"{VIEW}.folio_profile", return_value=PROFILE)


@pytest.fixture(autouse=True)
def emails(mocker):
    return mocker.patch(f"{VIEW}.report_emails", return_value=REPORT_EMAILS)


@pytest.fixture
def fresh_token(mocker):
    return mocker.patch(
        f"{VIEW}.fresh_access_token",
        return_value=FreshToken("a.fresh.jwt", "a.new.refresh.jwt"),
    )


@pytest.fixture
def store_token(mocker):
    return mocker.patch(
        f"{VIEW}.store_user_token", return_value="folio_user_token_abc123"
    )


@pytest.fixture
def trigger(mocker):
    return mocker.patch(f"{VIEW}._trigger", return_value=RUN_ID)


@pytest.fixture
def state(mocker):
    return mocker.patch(f"{VIEW}.dag_run_state", return_value="success")


def submit(barcodes=b"barcode\n111\n222\n", service_point_id="sp-green", **data):
    return client.post(
        "/checkin",
        data={"service_point_id": service_point_id, **data},
        files={"upload_barcodes": ("truck.csv", BytesIO(barcodes), "text/csv")},
        follow_redirects=False,
    )


def write_report(reports_dir, rows, **meta):
    write_meta(
        RUN_ID,
        {
            "run_id": RUN_ID,
            "file_name": "truck.csv",
            "sunid": "jstaff",
            "service_point_name": "Green Circulation Desk",
            "total_barcodes": len(rows),
            "started": "2026-12-04T22:30:09",
            **meta,
        },
    )
    with (reports_dir / f"{RUN_ID}.jsonl").open("w") as fo:
        for row in rows:
            fo.write(json.dumps(row) + "\n")


def row(index, outcome, **fields):
    return {
        "index": index,
        "barcode": f"BC{index}",
        "outcome": outcome,
        "label": outcome,
        "status": "",
        "location": "",
        "in_transit_destination": "",
        "pieces": "",
        "title": f"Title {index}",
        "call_number": "",
        "enumeration": "",
        "pickup_service_point": "",
        "message": "",
        "folio_link": "",
        "request": False,
        "in_transit": False,
        **fields,
    }


REPORT_ROWS = [
    row(1, "checked_in", label="Checked in"),
    row(
        2,
        "request",
        label="Request — in transit to Green Circulation Desk",
        request=True,
        in_transit=True,
        in_transit_destination="Green Circulation Desk",
        pickup_service_point="Green Circulation Desk",
    ),
    row(3, "error", label="Item not found", message="Item not found"),
    row(
        4,
        "skipped",
        label="Skipped — needs manual check-in",
        status="Missing",
        folio_link="https://folio.example.edu/inventory/view/inst-4/hold-4/item-4",
    ),
    row(
        5,
        "error",
        label="Timed out — verify in FOLIO",
        folio_link="https://folio.example.edu/inventory/view/inst-5/hold-5/item-5",
    ),
    row(6, "in_transit", label="In transit to Law", in_transit=True, pieces="3"),
]


def test_form_shows_the_users_name_and_service_points():
    response = client.get("/")

    assert response.status_code == 200
    assert "Jo Staff" in response.text
    assert '<option value="sp-law" selected>Law Circulation Desk</option>' in (
        response.text
    )
    assert '<option value="sp-green" >Green Circulation Desk</option>' in (
        response.text
    )
    for email in REPORT_EMAILS:
        assert f'value="{email}"' in response.text


def test_form_describes_the_barcode_file():
    """Worded the same as the Google Scanning form's barcode file."""
    response = client.get("/")

    assert "A .txt or .csv file with one barcode per line." in response.text
    assert 'accept=".csv,.txt,text/csv,text/plain"' in response.text


def test_form_offers_to_clear_temporary_locations_unchecked():
    text = client.get("/").text

    assert (
        '<input type="checkbox" id="clear_temporary_location" '
        'name="clear_temporary_location" value="true">'
    ) in text


def test_form_says_the_submitter_gets_a_copy():
    text = client.get("/").text

    assert "You always get a copy, at jstaff@example.edu." in text
    assert "libsys developers" not in text


def test_form_has_no_copy_note_without_a_folio_email(profile):
    profile.return_value = {**PROFILE, "email": ""}

    assert "You always get a copy" not in client.get("/").text


def test_form_explains_why_it_cannot_be_used(profile):
    profile.side_effect = ProfileUnavailable("FOLIO assigns you no service points")

    response = client.get("/")

    assert "FOLIO assigns you no service points" in response.text
    assert 'action="checkin"' not in response.text


def test_check_in_triggers_with_only_the_token_key(fresh_token, store_token, trigger):
    response = submit(selected_emails=["circ@example.edu"])

    assert response.status_code == 303
    assert response.headers["location"] == (
        "report/manual__2026-12-04T22%3A30%3A09.266%2B00%3A00"
    )
    store_token.assert_called_once_with("a.fresh.jwt")
    conf = trigger.call_args.args[0]
    assert conf == {
        "barcodes": ["111", "222"],
        "service_point_id": "sp-green",
        "service_point_name": "Green Circulation Desk",
        "clear_temporary_location": False,
        "report_emails": ["jstaff@example.edu", "circ@example.edu"],
        "sunid": "testuser",
        "file_name": "truck.csv",
        "folio_token_key": "folio_user_token_abc123",
    }
    assert "a.fresh.jwt" not in json.dumps(conf)


def test_check_in_can_clear_temporary_locations(fresh_token, store_token, trigger):
    submit(clear_temporary_location="true")

    assert trigger.call_args.args[0]["clear_temporary_location"] is True


def test_service_point_not_assigned_to_the_user_is_refused(fresh_token, trigger):
    response = submit(service_point_id="sp-someone-elses")

    assert "Choose one of your service points" in response.text
    trigger.assert_not_called()


def test_report_emails_not_in_the_variable_are_dropped(
    fresh_token, store_token, trigger
):
    submit(selected_emails=["circ@example.edu", "attacker@example.com"])

    assert trigger.call_args.args[0]["report_emails"] == [
        "jstaff@example.edu",
        "circ@example.edu",
    ]


def test_the_submitter_always_gets_the_report(fresh_token, store_token, trigger):
    submit()

    assert trigger.call_args.args[0]["report_emails"] == ["jstaff@example.edu"]


def test_the_submitter_is_not_added_twice(emails, fresh_token, store_token, trigger):
    emails.return_value = [*REPORT_EMAILS, "jstaff@example.edu"]

    submit(selected_emails=["jstaff@example.edu", "circ@example.edu"])

    assert trigger.call_args.args[0]["report_emails"] == [
        "jstaff@example.edu",
        "circ@example.edu",
    ]


def test_no_submitter_copy_without_a_folio_email(
    profile, fresh_token, store_token, trigger
):
    profile.return_value = {**PROFILE, "email": ""}

    submit(selected_emails=["circ@example.edu"])

    assert trigger.call_args.args[0]["report_emails"] == ["circ@example.edu"]


def test_missing_file_is_refused(trigger):
    response = client.post("/checkin", data={"service_point_id": "sp-green"})

    assert "Choose a file of barcodes" in response.text
    trigger.assert_not_called()


def test_empty_file_is_refused(trigger):
    response = submit(barcodes=b"barcode\n\n")

    assert "has no barcodes" in response.text
    trigger.assert_not_called()


def test_too_many_barcodes_is_refused(trigger):
    barcodes = "\n".join(str(n) for n in range(1_001)).encode()

    response = submit(barcodes=barcodes)

    assert "1,001 barcodes; the limit is 1,000" in response.text
    trigger.assert_not_called()


def test_exactly_the_limit_is_accepted(fresh_token, store_token, trigger):
    barcodes = "\n".join(str(n) for n in range(1_000)).encode()

    assert submit(barcodes=barcodes).status_code == 303


def test_binary_file_is_refused(trigger):
    response = submit(barcodes=b"\xff\xfe\x00\x01")

    assert "plain text or CSV" in response.text
    trigger.assert_not_called()


def test_rotated_tokens_go_back_to_the_browser(fresh_token, store_token, trigger):
    """Keycloak revoked the browser's refresh token, so it gets the new pair."""
    response = submit()

    assert response.cookies["_access_token"] == "a.fresh.jwt"
    assert response.cookies["_refresh_token"] == "a.new.refresh.jwt"


def test_failed_refresh_sends_the_user_to_sign_in(fresh_token, store_token, trigger):
    """
    A redirect rather than a page, so the user returns to a form they can reload
    without the browser resubmitting this POST.
    """
    from airflow.api_fastapi.app import get_auth_manager

    fresh_token.return_value = None

    response = submit()

    assert response.status_code == 303
    assert response.headers["location"] == get_auth_manager().get_url_login(
        next_url="/?renewed=1"
    )
    assert response.cookies[NEXT_COOKIE_NAME] == "%2F%3Frenewed%3D1"
    store_token.assert_not_called()
    trigger.assert_not_called()


def test_form_after_a_renewed_sign_in_asks_for_the_file_again():
    assert "Choose the barcode file again" in client.get("/?renewed=1").text
    assert "Choose the barcode file again" not in client.get("/").text


def test_failed_trigger_discards_the_token(mocker, fresh_token, store_token, trigger):
    trigger.side_effect = RuntimeError("API down")
    delete = mocker.patch("airflow.models.Variable.delete")

    response = submit()

    assert "Could not start the check-in" in response.text
    delete.assert_called_once_with("folio_user_token_abc123")


def test_failed_trigger_still_keeps_the_rotated_tokens(
    mocker, fresh_token, store_token, trigger
):
    trigger.side_effect = RuntimeError("API down")
    mocker.patch("airflow.models.Variable.delete")

    response = submit()

    assert response.cookies["_refresh_token"] == "a.new.refresh.jwt"


def test_report_rows_in_file_order_with_highlights(reports_dir, state):
    write_report(reports_dir, REPORT_ROWS)

    response = client.get(f"/report/{RUN_ID}")

    assert response.status_code == 200
    text = response.text
    positions = [text.index(f'data-index="{n}"') for n in range(1, 7)]
    assert positions == sorted(positions)
    for index, css in [
        (1, "checked_in"),
        (2, "request"),
        (3, "error"),
        (4, "skipped"),
        (5, "error"),
        (6, "in_transit"),
    ]:
        assert f'<tr class="{css}" data-index="{index}">' in text


def test_report_links_back_to_the_form(reports_dir, state):
    write_report(reports_dir, REPORT_ROWS)

    text = client.get(f"/report/{RUN_ID}").text

    # From /bulk_checkin/report/{run_id}, ../ is the app's home.
    assert '<a href="../">&larr; Back to Bulk Check-in</a>' in text


@pytest.mark.parametrize("cleared", [True, False])
def test_report_says_whether_temporary_locations_were_cleared(
    reports_dir, state, cleared
):
    write_report(reports_dir, REPORT_ROWS, clear_temporary_location=cleared)

    text = client.get(f"/report/{RUN_ID}").text

    assert ("Temporary locations cleared before check-in." in text) is cleared


def test_report_folio_links_only_on_skipped_and_timed_out_rows(reports_dir, state):
    write_report(reports_dir, REPORT_ROWS)

    text = client.get(f"/report/{RUN_ID}").text

    assert text.count("Open in FOLIO") == 2
    assert "/inventory/view/inst-4/hold-4/item-4" in text
    assert "/inventory/view/inst-5/hold-5/item-5" in text


def test_report_conditional_columns(reports_dir, state):
    write_report(reports_dir, REPORT_ROWS)

    text = client.get(f"/report/{RUN_ID}").text

    assert "<td>3</td>" in text  # pieces on the multi-piece row
    assert text.count("<td>Green Circulation Desk</td>") == 2  # destination, pickup


def test_report_summary_counts(reports_dir, state):
    write_report(reports_dir, REPORT_ROWS)

    text = client.get(f"/report/{RUN_ID}").text

    assert "Total processed <strong>6</strong>" in text
    assert "Checked in <strong>3</strong>" in text
    assert "Errors <strong>2</strong>" in text
    assert "Skipped (needs manual check-in) <strong>1</strong>" in text
    assert "With requests <strong>1</strong>" in text
    assert "In transit <strong>2</strong>" in text


def test_active_report_shows_progress_and_rows_so_far(reports_dir, state):
    state.return_value = "running"
    write_report(reports_dir, REPORT_ROWS[:2], total_barcodes=10)

    text = client.get(f"/report/{RUN_ID}").text

    assert '<progress max="10" value="2">' in text
    assert "2 of 10 barcodes processed" in text
    assert 'data-index="2"' in text


def test_report_before_the_run_writes_anything(state):
    state.return_value = "queued"

    response = client.get(f"/report/{RUN_ID}")

    assert response.status_code == 200
    assert "Waiting to start" in response.text


def test_unknown_report_is_not_found(state):
    state.return_value = None

    assert client.get("/report/no_such_run").status_code == 404


@pytest.mark.parametrize("run_id", ["..%2F..%2Fetc%2Fpasswd", ".hidden"])
def test_report_outside_the_reports_dir_is_not_found(run_id, state):
    assert client.get(f"/report/{run_id}").status_code == 404


def test_progress(reports_dir, state):
    state.return_value = "running"
    write_report(reports_dir, REPORT_ROWS[:2], total_barcodes=10)

    response = client.get(f"/report/{RUN_ID}/progress")

    assert response.json() == {"processed": 2, "total": 10, "state": "running"}


def test_download_csv(reports_dir):
    write_report(reports_dir, REPORT_ROWS)

    response = client.get(f"/report/{RUN_ID}/download")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/csv")
    lines = response.text.splitlines()
    assert lines[0].startswith("#,Barcode,Outcome")
    assert len(lines) == 7
    assert "/inventory/view/inst-4/hold-4/item-4" in lines[4]


def test_home_lists_saved_reports_newest_first(reports_dir):
    write_meta(
        "older",
        {"run_id": "older", "file_name": "a.csv", "started": "2026-12-01T10:00"},
    )
    write_meta(
        "newer",
        {"run_id": "newer", "file_name": "b.csv", "started": "2026-12-03T10:00"},
    )

    text = client.get("/").text

    assert text.index("b.csv") < text.index("a.csv")
    assert 'href="report/newer"' in text


class FakeFolio:
    def __init__(self, responses):
        self.responses = responses

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def folio_get(self, path, key=None, query_params=None, **kwargs):
        return self.responses[path]


@pytest.fixture
def folio(mocker):
    responses = {
        "/users/user-1": {
            "username": "jstaff",
            "personal": {
                "firstName": "Joanna",
                "preferredFirstName": "Jo",
                "lastName": "Staff",
                "email": "jstaff@example.edu",
            },
        },
        "/service-points-users": [
            {
                "servicePointsIds": ["sp-law", "sp-green"],
                "defaultServicePointId": "sp-law",
            }
        ],
        "/service-points": [LAW, GREEN],
    }
    mocker.patch(f"{VIEW}.token_user_id", return_value="user-1")
    mocker.patch(f"{VIEW}.folio_client_for_user", return_value=FakeFolio(responses))
    return responses


def test_folio_profile(folio):
    assert folio_profile("a.jwt") == {
        "name": "Jo Staff",
        "email": "jstaff@example.edu",
        "service_points": [GREEN, LAW],
        "default_service_point_id": "sp-law",
    }


def test_folio_profile_without_a_token():
    with pytest.raises(ProfileUnavailable, match="Keycloak sign-in"):
        folio_profile(None)


def test_folio_profile_without_a_folio_user_id(mocker):
    mocker.patch(f"{VIEW}.token_user_id", return_value=None)

    with pytest.raises(ProfileUnavailable, match="no FOLIO user ID"):
        folio_profile("a.jwt")


def test_folio_profile_without_service_points(folio):
    folio["/service-points-users"] = []

    with pytest.raises(ProfileUnavailable, match="no service points"):
        folio_profile("a.jwt")
