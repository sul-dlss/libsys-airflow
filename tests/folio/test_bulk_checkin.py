import copy
import json

import httpx
import pytest

from airflow.sdk import Variable

from libsys_airflow.plugins.folio.circulation import bulk_checkin
from libsys_airflow.plugins.folio.circulation.bulk_checkin import (
    CLEAR_TIMED_OUT,
    SESSION_EXPIRED,
    TIMED_OUT,
    check_in_barcodes,
    email_report,
    parse_barcodes,
    read_meta,
    read_rows,
    report_paths,
    row_from_checkin,
    saved_reports,
    summarize,
    write_meta,
)
from libsys_airflow.plugins.shared.folio_client import UserTokenUnusable

RUN_ID = "manual__2026-12-04T22:30:09.266+00:00"
SERVICE_POINT_ID = "a5dbb3dc-84f8-4eb3-8bfe-c61f74a9e92d"

# A check-in that fills a request, as FOLIO answers it. The requester is made up; a real
# response carries the patron's name, barcode and home address there.
REQUEST_IN_TRANSIT = {
    "item": {
        "id": "46e98260-4042-5c47-8c21-31a65a92fd46",
        "holdingsRecordId": "21eef6a3-1756-5e29-9682-55f2ae9d32bd",
        "instanceId": "4a219bf5-7366-59ed-a7cf-316e730bca0e",
        "title": "Severance / Ling Ma.",
        "barcode": "36105229934786",
        "callNumber": "PS3613 .A14 S49 2018",
        "status": {"name": "In transit"},
        "inTransitDestinationServicePointId": SERVICE_POINT_ID,
        "inTransitDestinationServicePoint": {
            "id": SERVICE_POINT_ID,
            "name": "Green Circulation Desk",
        },
        "location": {"name": "Green Stacks"},
        "materialType": {"name": "book"},
    },
    "staffSlipContext": {
        "item": {
            "title": "Severance / Ling Ma.",
            "barcode": "36105229934786",
            "status": "In transit",
            "enumeration": None,
            "volume": None,
            "chronology": None,
            "numberOfPieces": "1",
            "callNumber": "PS3613 .A14 S49 2018",
            "callNumberPrefix": None,
            "callNumberSuffix": None,
            "toServicePoint": "Green Circulation Desk",
        },
        "request": {
            "requestID": "879427b0-a854-4663-9917-fd35c2dd8671",
            "servicePointPickup": "Green Circulation Desk",
        },
        "requester": {
            "firstName": "Pat",
            "lastName": "Testpatron",
            "barcode": "0000000",
            "primaryAddressLine1": "123 Example Street",
            "primaryCity": "Nowhere",
        },
    },
    "inHouseUse": False,
}

AVAILABLE = {
    "item": {
        "id": "7f0f1c55-0000-4000-8000-000000000002",
        "title": "A plain book",
        "barcode": "36105000000002",
        "status": {"name": "Available"},
        "location": {"name": "Green Stacks"},
    },
    "staffSlipContext": {
        "item": {"callNumber": "QA76 .A1", "numberOfPieces": None},
    },
}


def inventory_item(barcode, status="Checked out", **extra):
    return {
        "id": f"item-{barcode}",
        "holdingsRecordId": f"holdings-{barcode}",
        "barcode": barcode,
        "title": f"Title {barcode}",
        "status": {"name": status},
        "effectiveLocation": {"name": "Green Stacks"},
        "effectiveCallNumberComponents": {"callNumber": f"CALL {barcode}"},
        **extra,
    }


def status_error(status_code, body):
    request = httpx.Request("POST", "https://folio.example.edu/x")
    return httpx.HTTPStatusError(
        "error",
        request=request,
        response=httpx.Response(status_code, json=body, request=request),
    )


class FakeFolio:
    """
    Answers lookups from ``items`` (barcode -> inventory item, or an exception),
    holdings lookups from ``holdings`` (holdings ID -> record, or an exception; by
    default one whose instance is ``instance-{holdings ID}``), and check-ins from
    ``checkins`` (barcode -> response, or an exception). Item updates are recorded in
    ``puts``, and raise whatever ``put_errors`` (item ID -> exception) holds.
    """

    def __init__(self, items=None, checkins=None, holdings=None, put_errors=None):
        self.items = items or {}
        self.checkins = checkins or {}
        self.holdings = holdings or {}
        self.put_errors = put_errors or {}
        self.holdings_lookups = []
        self.posts = []
        self.puts = []

    def folio_get(self, path, key=None, query_params=None, **kwargs):
        if path.startswith("/holdings-storage/holdings/"):
            holdings_id = path.rsplit("/", 1)[1]
            self.holdings_lookups.append(holdings_id)
            record = self.holdings.get(
                holdings_id,
                {"id": holdings_id, "instanceId": f"instance-{holdings_id}"},
            )
            if isinstance(record, Exception):
                raise record
            return record
        barcode = query_params["query"].split('"')[1]
        item = self.items.get(barcode)
        if isinstance(item, Exception):
            raise item
        return [item] if item else []

    def folio_put(self, path, payload):
        self.puts.append((path, payload))
        error = self.put_errors.get(payload["id"])
        if error:
            raise error

    def folio_post(self, path, payload):
        self.posts.append(payload)
        response = self.checkins[payload["itemBarcode"]]
        if isinstance(response, Exception):
            raise response
        return response


@pytest.fixture(autouse=True)
def reports_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(bulk_checkin, "REPORTS_DIR", tmp_path)
    return tmp_path


@pytest.fixture(autouse=True)
def variables(monkeypatch):
    values = {
        "FOLIO_URL": "https://folio.example.edu",
        "EMAIL_DEVS": "devs@example.edu",
    }
    monkeypatch.setattr(Variable, "get", lambda key, *args, **kwargs: values[key])


@pytest.mark.parametrize(
    "text, expected",
    [
        ("111\n222\n", ["111", "222"]),
        ("barcode\n111\n222\n", ["111", "222"]),
        ("Barcode\r\n111\r\n", ["111"]),
        ("﻿barcode\n111\n", ["111"]),
        ("111\n\n  \n222\n", ["111", "222"]),
        ("  111  \n", ["111"]),
        ('"111",extra\n', ["111"]),
        ("111\n222\n111\n", ["111", "222", "111"]),
        ("", []),
        ("barcode\n", []),
    ],
)
def test_parse_barcodes(text, expected):
    assert parse_barcodes(text) == expected


def test_report_paths():
    results, meta = report_paths(RUN_ID)

    assert results.name == f"{RUN_ID}.jsonl"
    assert meta.name == f"{RUN_ID}.meta.json"


@pytest.mark.parametrize("run_id", ["../etc/passwd", "a/b", "..", ".hidden", ""])
def test_report_paths_refuses_paths_outside_the_reports(run_id):
    with pytest.raises(ValueError):
        report_paths(run_id)


def test_row_for_a_request_in_transit():
    row = row_from_checkin(1, "36105229934786", REQUEST_IN_TRANSIT, {})

    assert row["outcome"] == "request"
    assert row["label"] == "Request — in transit to Green Circulation Desk"
    assert row["request"] and row["in_transit"]
    assert row["status"] == "In transit"
    assert row["location"] == "Green Stacks"
    assert row["in_transit_destination"] == "Green Circulation Desk"
    assert row["pickup_service_point"] == "Green Circulation Desk"
    assert row["title"] == "Severance / Ling Ma."
    assert row["call_number"] == "PS3613 .A14 S49 2018"
    assert row["pieces"] == ""
    assert row["enumeration"] == ""
    assert row["folio_link"] == ""


def test_row_keeps_no_patron_data():
    row = json.dumps(row_from_checkin(1, "36105229934786", REQUEST_IN_TRANSIT, {}))

    for value in REQUEST_IN_TRANSIT["staffSlipContext"]["requester"].values():
        assert value not in row


def test_row_for_a_plain_check_in():
    row = row_from_checkin(1, "36105000000002", AVAILABLE, {})

    assert row["outcome"] == "checked_in"
    assert row["label"] == "Checked in"
    assert not row["request"] and not row["in_transit"]
    assert row["in_transit_destination"] == ""
    assert row["pickup_service_point"] == ""


def test_row_for_in_transit_without_a_request():
    response = copy.deepcopy(REQUEST_IN_TRANSIT)
    del response["staffSlipContext"]["request"]

    row = row_from_checkin(1, "36105229934786", response, {})

    assert row["outcome"] == "in_transit"
    assert row["label"] == "In transit to Green Circulation Desk"
    assert row["in_transit"] and not row["request"]


@pytest.mark.parametrize(
    "pieces, shown", [("3", "3"), (2, "2"), ("1", ""), (None, ""), ("", ""), ("x", "")]
)
def test_pieces_shown_only_for_multipiece_items(pieces, shown):
    response = copy.deepcopy(AVAILABLE)
    response["staffSlipContext"]["item"]["numberOfPieces"] = pieces

    assert row_from_checkin(1, "1", response, {})["pieces"] == shown


def test_call_number_and_enumeration_are_joined():
    response = copy.deepcopy(AVAILABLE)
    response["staffSlipContext"]["item"].update(
        {
            "callNumberPrefix": "FOLIO",
            "callNumberSuffix": "c.2",
            "volume": "v.3",
            "enumeration": "no.4",
            "chronology": "1999",
        }
    )

    row = row_from_checkin(1, "1", response, {})

    assert row["call_number"] == "FOLIO QA76 .A1 c.2"
    assert row["enumeration"] == "v.3 no.4 1999"


def test_check_in_notes_come_from_the_lookup():
    item = inventory_item(
        "1",
        circulationNotes=[
            {"noteType": "Check in", "note": "Has a CD in the back"},
            {"noteType": "Check out", "note": "Not this one"},
        ],
    )

    row = row_from_checkin(1, "1", AVAILABLE, item)

    assert row["message"] == "Has a CD in the back"


def test_check_in_barcodes_in_file_order():
    folio = FakeFolio(
        items={
            "36105229934786": inventory_item("36105229934786"),
            "36105000000002": inventory_item("36105000000002"),
        },
        checkins={"36105229934786": REQUEST_IN_TRANSIT, "36105000000002": AVAILABLE},
    )

    check_in_barcodes(
        folio, RUN_ID, ["36105000000002", "36105229934786"], SERVICE_POINT_ID
    )

    rows = read_rows(RUN_ID)
    assert [row["barcode"] for row in rows] == ["36105000000002", "36105229934786"]
    assert [row["index"] for row in rows] == [1, 2]
    assert [row["outcome"] for row in rows] == ["checked_in", "request"]


def test_check_ins_share_one_session_and_service_point():
    folio = FakeFolio(
        items={"1": inventory_item("1"), "2": inventory_item("2")},
        checkins={"1": AVAILABLE, "2": AVAILABLE},
    )

    check_in_barcodes(folio, RUN_ID, ["1", "2"], SERVICE_POINT_ID)

    assert len({post["sessionId"] for post in folio.posts}) == 1
    assert {post["servicePointId"] for post in folio.posts} == {SERVICE_POINT_ID}


def test_item_not_found_is_not_checked_in():
    folio = FakeFolio()

    check_in_barcodes(folio, RUN_ID, ["nope"], SERVICE_POINT_ID)

    (row,) = read_rows(RUN_ID)
    assert row["outcome"] == "error"
    assert row["message"] == "Item not found"
    assert row["folio_link"] == ""
    assert folio.posts == []


@pytest.mark.parametrize("status", sorted(bulk_checkin.WARNING_STATUSES))
def test_warning_status_is_skipped(status):
    folio = FakeFolio(items={"1": inventory_item("1", status=status)})

    check_in_barcodes(folio, RUN_ID, ["1"], SERVICE_POINT_ID)

    (row,) = read_rows(RUN_ID)
    assert row["outcome"] == "skipped"
    assert row["label"] == "Skipped — needs manual check-in"
    assert row["status"] == status
    assert row["title"] == "Title 1"
    assert row["folio_link"] == (
        "https://folio.example.edu/inventory/view/instance-holdings-1/holdings-1/item-1"
    )
    assert folio.posts == []


def test_timeout_is_flagged_with_a_folio_link():
    folio = FakeFolio(
        items={"1": inventory_item("1")},
        checkins={"1": httpx.ReadTimeout("timed out")},
    )

    check_in_barcodes(folio, RUN_ID, ["1"], SERVICE_POINT_ID)

    (row,) = read_rows(RUN_ID)
    assert row["outcome"] == "error"
    assert row["message"] == TIMED_OUT
    assert row["folio_link"].endswith("/instance-holdings-1/holdings-1/item-1")
    assert len(folio.posts) == 1


def test_folio_link_uses_the_items_own_instance_id():
    """No holdings lookup when the item already says which instance it belongs to."""
    folio = FakeFolio(
        items={"1": inventory_item("1", status="Missing", instanceId="instance-a")}
    )

    check_in_barcodes(folio, RUN_ID, ["1"], SERVICE_POINT_ID)

    (row,) = read_rows(RUN_ID)
    assert row["folio_link"].endswith("/inventory/view/instance-a/holdings-1/item-1")
    assert folio.holdings_lookups == []


@pytest.mark.parametrize(
    "failure", [RuntimeError("boom"), UserTokenUnusable("expired")]
)
def test_failed_holdings_lookup_costs_only_the_link(failure):
    """A timed-out check-in may have happened, so the row must still say timed out."""
    folio = FakeFolio(
        items={"1": inventory_item("1")},
        checkins={"1": httpx.ReadTimeout("timed out")},
        holdings={"holdings-1": failure},
    )

    check_in_barcodes(folio, RUN_ID, ["1"], SERVICE_POINT_ID)

    (row,) = read_rows(RUN_ID)
    assert row["message"] == TIMED_OUT
    assert row["folio_link"] == ""


def test_no_folio_link_without_a_holdings_record():
    item = inventory_item("1", status="Missing")
    del item["holdingsRecordId"]
    folio = FakeFolio(items={"1": item})

    check_in_barcodes(folio, RUN_ID, ["1"], SERVICE_POINT_ID)

    (row,) = read_rows(RUN_ID)
    assert row["outcome"] == "skipped"
    assert row["folio_link"] == ""


def test_validation_error_uses_folios_message():
    folio = FakeFolio(
        items={"1": inventory_item("1")},
        checkins={
            "1": status_error(422, {"errors": [{"message": "Item is in use"}]}),
        },
    )

    check_in_barcodes(folio, RUN_ID, ["1"], SERVICE_POINT_ID)

    (row,) = read_rows(RUN_ID)
    assert row["outcome"] == "error"
    assert row["message"] == "Item is in use"
    assert row["title"] == "Title 1"
    assert row["folio_link"] == ""


def test_one_failure_does_not_stop_the_rest():
    folio = FakeFolio(
        items={"1": RuntimeError("boom"), "2": inventory_item("2")},
        checkins={"2": AVAILABLE},
    )

    check_in_barcodes(folio, RUN_ID, ["1", "2"], SERVICE_POINT_ID)

    assert [row["outcome"] for row in read_rows(RUN_ID)] == ["error", "checked_in"]


def test_unusable_token_stops_and_marks_the_rest():
    folio = FakeFolio(
        items={"1": inventory_item("1"), "2": inventory_item("2")},
        checkins={"1": AVAILABLE, "2": UserTokenUnusable("expired")},
    )

    with pytest.raises(UserTokenUnusable):
        check_in_barcodes(folio, RUN_ID, ["1", "2", "3"], SERVICE_POINT_ID)

    rows = read_rows(RUN_ID)
    assert [row["outcome"] for row in rows] == [
        "checked_in",
        "not_processed",
        "not_processed",
    ]
    assert rows[2]["message"] == SESSION_EXPIRED


def test_resume_skips_rows_already_written():
    folio = FakeFolio(
        items={"1": inventory_item("1"), "2": inventory_item("2")},
        checkins={"1": AVAILABLE, "2": AVAILABLE},
    )
    check_in_barcodes(folio, RUN_ID, ["1"], SERVICE_POINT_ID)
    folio.posts.clear()

    check_in_barcodes(folio, RUN_ID, ["1", "2"], SERVICE_POINT_ID)

    assert [post["itemBarcode"] for post in folio.posts] == ["2"]
    assert len(read_rows(RUN_ID)) == 2


def test_duplicates_are_checked_in_and_marked():
    folio = FakeFolio(items={"1": inventory_item("1")}, checkins={"1": AVAILABLE})

    check_in_barcodes(folio, RUN_ID, ["1", "1"], SERVICE_POINT_ID)

    rows = read_rows(RUN_ID)
    assert "duplicate_of" not in rows[0]
    assert rows[1]["duplicate_of"] == 1


GREEN_RESERVES = {"id": "loc-reserves", "name": "Green Reserves"}


def with_temporary_location(barcode, **extra):
    return inventory_item(barcode, temporaryLocation=GREEN_RESERVES, **extra)


def test_temporary_location_is_cleared_before_check_in():
    item = with_temporary_location("1", circulationNotes=[])
    folio = FakeFolio(items={"1": item}, checkins={"1": AVAILABLE})

    check_in_barcodes(
        folio, RUN_ID, ["1"], SERVICE_POINT_ID, clear_temporary_location=True
    )

    ((path, payload),) = folio.puts
    assert path == "/inventory/items/item-1"
    assert "temporaryLocation" not in payload
    assert payload["barcode"] == "1"
    # The lookup is left as it was.
    assert item["temporaryLocation"] == GREEN_RESERVES
    assert len(folio.posts) == 1
    (row,) = read_rows(RUN_ID)
    assert row["outcome"] == "checked_in"
    assert row["message"] == "Temporary location Green Reserves cleared"


def test_cleared_location_comes_before_the_check_in_notes():
    item = with_temporary_location(
        "1", circulationNotes=[{"noteType": "Check in", "note": "Has a CD"}]
    )
    folio = FakeFolio(items={"1": item}, checkins={"1": AVAILABLE})

    check_in_barcodes(
        folio, RUN_ID, ["1"], SERVICE_POINT_ID, clear_temporary_location=True
    )

    (row,) = read_rows(RUN_ID)
    assert row["message"] == "Temporary location Green Reserves cleared; Has a CD"


def test_temporary_location_is_kept_by_default():
    folio = FakeFolio(
        items={"1": with_temporary_location("1")}, checkins={"1": AVAILABLE}
    )

    check_in_barcodes(folio, RUN_ID, ["1"], SERVICE_POINT_ID)

    assert folio.puts == []
    assert len(folio.posts) == 1


def test_no_update_for_an_item_without_a_temporary_location():
    folio = FakeFolio(items={"1": inventory_item("1")}, checkins={"1": AVAILABLE})

    check_in_barcodes(
        folio, RUN_ID, ["1"], SERVICE_POINT_ID, clear_temporary_location=True
    )

    assert folio.puts == []
    (row,) = read_rows(RUN_ID)
    assert row["message"] == ""


def test_skipped_item_keeps_its_temporary_location():
    folio = FakeFolio(items={"1": with_temporary_location("1", status="Missing")})

    check_in_barcodes(
        folio, RUN_ID, ["1"], SERVICE_POINT_ID, clear_temporary_location=True
    )

    assert folio.puts == []
    assert folio.posts == []
    (row,) = read_rows(RUN_ID)
    assert row["outcome"] == "skipped"


def test_failed_clear_is_an_error_and_not_checked_in():
    folio = FakeFolio(
        items={"1": with_temporary_location("1")},
        checkins={"1": AVAILABLE},
        put_errors={
            "item-1": status_error(409, {"errors": [{"message": "Version conflict"}]})
        },
    )

    check_in_barcodes(
        folio, RUN_ID, ["1"], SERVICE_POINT_ID, clear_temporary_location=True
    )

    assert folio.posts == []
    (row,) = read_rows(RUN_ID)
    assert row["outcome"] == "error"
    assert row["message"] == "Could not clear temporary location: Version conflict"
    assert row["title"] == "Title 1"


def test_timed_out_clear_is_flagged_and_not_checked_in():
    folio = FakeFolio(
        items={"1": with_temporary_location("1")},
        checkins={"1": AVAILABLE},
        put_errors={"item-1": httpx.ReadTimeout("timed out")},
    )

    check_in_barcodes(
        folio, RUN_ID, ["1"], SERVICE_POINT_ID, clear_temporary_location=True
    )

    assert folio.posts == []
    (row,) = read_rows(RUN_ID)
    assert row["outcome"] == "error"
    assert row["message"] == CLEAR_TIMED_OUT
    assert row["folio_link"].endswith("/instance-holdings-1/holdings-1/item-1")


def test_failed_check_in_after_a_clear_says_it_was_cleared():
    folio = FakeFolio(
        items={"1": with_temporary_location("1")},
        checkins={"1": httpx.ReadTimeout("timed out")},
    )

    check_in_barcodes(
        folio, RUN_ID, ["1"], SERVICE_POINT_ID, clear_temporary_location=True
    )

    (row,) = read_rows(RUN_ID)
    assert row["label"] == TIMED_OUT
    assert row["message"] == f"Temporary location Green Reserves cleared; {TIMED_OUT}"


def test_unusable_token_while_clearing_stops_the_run():
    folio = FakeFolio(
        items={"1": with_temporary_location("1")},
        put_errors={"item-1": UserTokenUnusable("expired")},
    )

    with pytest.raises(UserTokenUnusable):
        check_in_barcodes(
            folio, RUN_ID, ["1", "2"], SERVICE_POINT_ID, clear_temporary_location=True
        )

    assert [row["outcome"] for row in read_rows(RUN_ID)] == [
        "not_processed",
        "not_processed",
    ]


def test_a_half_written_line_is_ignored(reports_dir):
    (reports_dir / f"{RUN_ID}.jsonl").write_text(
        '{"index": 1, "outcome": "error"}\n{"ind'
    )

    assert len(read_rows(RUN_ID)) == 1


def test_summarize():
    rows = [
        {"outcome": "checked_in"},
        {"outcome": "request", "request": True, "in_transit": True},
        {"outcome": "in_transit", "in_transit": True},
        {"outcome": "error"},
        {"outcome": "skipped"},
        {"outcome": "not_processed"},
    ]

    assert summarize(rows) == {
        "total": 6,
        "checked_in": 3,
        "errors": 1,
        "skipped": 1,
        "not_processed": 1,
        "requests": 1,
        "in_transit": 2,
    }


def test_saved_reports_newest_first():
    write_meta("older", {"run_id": "older", "started": "2026-12-01T10:00:00"})
    write_meta("newer", {"run_id": "newer", "started": "2026-12-03T10:00:00"})

    assert [meta["run_id"] for meta in saved_reports()] == ["newer", "older"]


def test_email_report(mocker):
    send = mocker.patch(f"{bulk_checkin.__name__}.send_email_with_server_name")
    write_meta(
        RUN_ID,
        {
            "file_name": "truck.csv",
            "sunid": "jdoe",
            "service_point_name": "Green Circulation Desk",
            "report_emails": ["circ@example.edu"],
        },
    )
    folio = FakeFolio(
        items={"1": inventory_item("1"), "2": inventory_item("2", status="Missing")},
        checkins={"1": AVAILABLE},
    )
    check_in_barcodes(folio, RUN_ID, ["1", "2"], SERVICE_POINT_ID)

    email_report(RUN_ID)

    kwargs = send.call_args.kwargs
    assert kwargs["to"] == ["circ@example.edu", "devs@example.edu"]
    assert "truck.csv" in kwargs["subject"]
    assert "Checked in successfully: 1" in kwargs["html_content"]
    assert "Skipped, needing manual check-in: 1" in kwargs["html_content"]
    assert "http://localhost:8080/bulk_checkin/report/" in kwargs["html_content"]
    # The counts are saved for the home page's list of reports.
    assert read_meta(RUN_ID)["checked_in"] == 1
    assert "Temporary locations cleared" not in kwargs["html_content"]


def test_email_report_says_temporary_locations_were_cleared(mocker):
    send = mocker.patch(f"{bulk_checkin.__name__}.send_email_with_server_name")
    write_meta(RUN_ID, {"file_name": "truck.csv", "clear_temporary_location": True})

    email_report(RUN_ID)

    assert "Temporary locations cleared before check-in." in (
        send.call_args.kwargs["html_content"]
    )
