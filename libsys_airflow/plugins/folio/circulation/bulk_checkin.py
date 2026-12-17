"""
Checks in a file of barcodes as the signed-in FOLIO user, for the Bulk Check-in app.

Barcodes are checked in one at a time in file order: the order items came off the truck,
and the order that decides which copy fills a title-level request. Each result is
appended to ``{run_id}.jsonl`` as soon as it is known, so the one file drives the
progress bar, the report page, the CSV download and the email.

Only the fields the report shows are kept. A check-in response also carries the
requesting patron (``staffSlipContext.requester``) and, for a returned loan, the
borrower. Reports are kept indefinitely and readable by every Airflow user, so neither
is written to the report or the logs.
"""

import csv
import io
import json
import logging
import pathlib
import uuid

from datetime import datetime, timezone

import httpx

from airflow.sdk import Variable
from jinja2 import Template

from libsys_airflow.plugins.shared.folio_client import UserTokenUnusable
from libsys_airflow.plugins.shared.utils import (
    plugin_app_url,
    send_email_with_server_name,
)

logger = logging.getLogger(__name__)

REPORTS_DIR = pathlib.Path("/opt/airflow/circ/bulk_checkin")

MAX_BARCODES = 1_000

# Statuses FOLIO's Check-in app asks staff to confirm. Check-in would move these items to
# Available, In transit or Awaiting pickup, and for lost or claimed returned items it also
# settles fees or the loan, so they are left for staff to check in by hand.
WARNING_STATUSES = frozenset(
    {
        "Aged to lost",
        "Claimed returned",
        "Declared lost",
        "In process",
        "Long missing",
        "Missing",
        "Restricted",
        "Unavailable",
        "Withdrawn",
    }
)

# Row outcomes. A request or in-transit check-in is also a successful one.
CHECKED_IN = "checked_in"
REQUEST = "request"
IN_TRANSIT = "in_transit"
SKIPPED = "skipped"
ERROR = "error"
NOT_PROCESSED = "not_processed"
SUCCESSFUL = {CHECKED_IN, REQUEST, IN_TRANSIT}

TIMED_OUT = "Timed out — verify in FOLIO"
SESSION_EXPIRED = "Not processed — FOLIO session expired"
CLEAR_TIMED_OUT = "Timed out clearing temporary location — verify in FOLIO"


def parse_barcodes(text: str) -> list[str]:
    """
    Barcodes from an uploaded file: the first column of each non-blank line, in order,
    with an optional ``barcode`` header. Duplicates are kept in place.
    """
    barcodes = []
    for row in csv.reader(io.StringIO(text.lstrip("﻿"))):
        if row and row[0].strip():
            barcodes.append(row[0].strip())
    if barcodes and barcodes[0].lower() == "barcode":
        barcodes = barcodes[1:]
    return barcodes


def report_paths(run_id: str) -> tuple[pathlib.Path, pathlib.Path]:
    """
    The results and meta files for ``run_id``. Raises ``ValueError`` for a run ID that
    would land outside ``REPORTS_DIR``, since the view takes it from the URL.
    """
    results = (REPORTS_DIR / f"{run_id}.jsonl").resolve()
    if not run_id or run_id.startswith(".") or results.parent != REPORTS_DIR.resolve():
        raise ValueError(f"Not a bulk check-in run ID: {run_id!r}")
    return results, results.with_name(f"{run_id}.meta.json")


def write_meta(run_id: str, meta: dict) -> None:
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    _, meta_path = report_paths(run_id)
    meta_path.write_text(json.dumps(meta, indent=2))


def read_meta(run_id: str) -> dict | None:
    _, meta_path = report_paths(run_id)
    if not meta_path.exists():
        return None
    return json.loads(meta_path.read_text())


def read_rows(run_id: str) -> list[dict]:
    results, _ = report_paths(run_id)
    if not results.exists():
        return []
    with results.open() as fo:
        # A line can be half written while the run is still appending to it.
        rows = []
        for line in fo:
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                break
        return rows


def saved_reports() -> list[dict]:
    """Every saved report's meta, newest first."""
    if not REPORTS_DIR.exists():
        return []
    metas = []
    for meta_path in REPORTS_DIR.glob("*.meta.json"):
        try:
            metas.append(json.loads(meta_path.read_text()))
        except (OSError, json.JSONDecodeError):
            logger.warning(f"Unreadable bulk check-in meta {meta_path.name}")
    return sorted(metas, key=lambda meta: meta.get("started", ""), reverse=True)


def folio_item_url(folio_client, item: dict) -> str:
    """
    The item's record in FOLIO's Inventory UI, or "" if it cannot be built.

    Inventory opens an item only at ``/inventory/view/{instance}/{holdings}/{item}``; a
    search link by item UUID does not reach it. The instance ID comes from the item when
    it carries one, otherwise from its holdings record. Best effort: a failed lookup costs
    the row its link, never its outcome, since a timed-out check-in may already have
    happened by the time this runs.
    """
    item_id = item.get("id")
    holdings_id = item.get("holdingsRecordId")
    instance_id = item.get("instanceId")
    if item_id and holdings_id and not instance_id:
        try:
            holdings = folio_client.folio_get(
                f"/holdings-storage/holdings/{holdings_id}"
            )
            instance_id = (holdings or {}).get("instanceId")
        except Exception as error:
            logger.warning(f"No FOLIO link for item {item_id}: {_message(error)}")
    if not (item_id and holdings_id and instance_id):
        return ""
    return (
        f"{Variable.get('FOLIO_URL')}/inventory/view/"
        f"{instance_id}/{holdings_id}/{item_id}"
    )


def summarize(rows: list[dict]) -> dict:
    return {
        "total": len(rows),
        "checked_in": sum(1 for row in rows if row["outcome"] in SUCCESSFUL),
        "errors": sum(1 for row in rows if row["outcome"] == ERROR),
        "skipped": sum(1 for row in rows if row["outcome"] == SKIPPED),
        "not_processed": sum(1 for row in rows if row["outcome"] == NOT_PROCESSED),
        "requests": sum(1 for row in rows if row.get("request")),
        "in_transit": sum(1 for row in rows if row.get("in_transit")),
    }


def check_in_barcodes(
    folio_client,
    run_id: str,
    barcodes: list[str],
    service_point_id: str,
    clear_temporary_location: bool = False,
) -> None:
    """
    Checks in each barcode in order, appending its row to the run's results file.

    Resumes after the last row written, which matters only if the worker died partway.
    A check-in that fails is recorded and the loop moves on; one is never re-sent by this
    code. When the user's token stops working, the rest are recorded as not processed
    and ``UserTokenUnusable`` is raised so the run shows as failed.

    With ``clear_temporary_location``, an item's temporary location is removed before it
    is checked in, so check-in routes it by its permanent location.
    """
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    results, _ = report_paths(run_id)
    done = len(read_rows(run_id))
    # Stable for the run, so FOLIO batches patron notices for the whole file.
    session_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"bulk_checkin/{run_id}"))
    first_seen: dict[str, int] = {}

    with results.open("a") as fo:
        for index, barcode in enumerate(barcodes, start=1):
            duplicate_of = first_seen.setdefault(barcode, index)
            if index <= done:
                continue
            try:
                row = check_in_barcode(
                    folio_client,
                    index,
                    barcode,
                    service_point_id,
                    session_id,
                    clear_temporary_location,
                )
            except UserTokenUnusable:
                logger.error(f"FOLIO token unusable at row {index}; stopping")
                for rest, rest_barcode in enumerate(barcodes[index - 1 :], start=index):
                    _write(fo, _row(rest, rest_barcode, NOT_PROCESSED, SESSION_EXPIRED))
                raise

            if duplicate_of != index:
                row["duplicate_of"] = duplicate_of
            _write(fo, row)
            logger.info(f"Row {index} barcode {barcode}: {row['outcome']}")


def check_in_barcode(
    folio_client,
    index: int,
    barcode: str,
    service_point_id: str,
    session_id: str,
    clear_temporary_location: bool = False,
) -> dict:
    """One barcode's report row. Only ``UserTokenUnusable`` escapes."""
    try:
        items = folio_client.folio_get(
            "/inventory/items",
            key="items",
            query_params={"query": f'barcode=="{_cql_escape(barcode)}"', "limit": 1},
        )
    except UserTokenUnusable:
        raise
    except Exception as error:
        return _row(index, barcode, ERROR, f"Item lookup failed: {_message(error)}")

    if not items:
        return _row(index, barcode, ERROR, "Item not found")

    item = items[0]
    status = (item.get("status") or {}).get("name", "")
    if status in WARNING_STATUSES:
        row = _row_from_item(index, barcode, item, SKIPPED, f"Status is {status}")
        row["folio_link"] = folio_item_url(folio_client, item)
        return row

    cleared = ""
    temporary_location = item.get("temporaryLocation")
    if clear_temporary_location and temporary_location:
        # Not checked in unless the clear succeeds: a check-in with the temporary
        # location still set would route the item by it.
        try:
            folio_client.folio_put(
                f"/inventory/items/{item['id']}",
                payload={k: v for k, v in item.items() if k != "temporaryLocation"},
            )
        except UserTokenUnusable:
            raise
        except httpx.TimeoutException:
            row = _row_from_item(index, barcode, item, ERROR, CLEAR_TIMED_OUT)
            row["folio_link"] = folio_item_url(folio_client, item)
            return row
        except Exception as error:
            return _row_from_item(
                index,
                barcode,
                item,
                ERROR,
                f"Could not clear temporary location: {_message(error)}",
            )
        name = temporary_location.get("name") or temporary_location.get("id")
        cleared = f"Temporary location {name} cleared"

    try:
        response = folio_client.folio_post(
            "/circulation/check-in-by-barcode",
            {
                "itemBarcode": barcode,
                "servicePointId": service_point_id,
                "checkInDate": datetime.now(timezone.utc).isoformat(),
                "sessionId": session_id,
            },
        )
    except UserTokenUnusable:
        raise
    except httpx.TimeoutException:
        row = _row_from_item(index, barcode, item, ERROR, TIMED_OUT)
        row["folio_link"] = folio_item_url(folio_client, item)
    except Exception as error:
        row = _row_from_item(index, barcode, item, ERROR, _message(error))
    else:
        row = row_from_checkin(index, barcode, response or {}, item)

    row["message"] = _join(cleared, row["message"], separator="; ")
    return row


def row_from_checkin(index: int, barcode: str, response: dict, item: dict) -> dict:
    """
    The report row for a successful check-in. ``item`` is the lookup made beforehand,
    which alone has the item's check-in notes.
    """
    checked_in = response.get("item") or {}
    slip = response.get("staffSlipContext") or {}
    slip_item = slip.get("item") or {}
    request = slip.get("request") or {}

    status = (checked_in.get("status") or {}).get("name", "")
    destination = (checked_in.get("inTransitDestinationServicePoint") or {}).get(
        "name", ""
    )
    in_transit = status == "In transit"
    has_request = bool(request)

    if has_request:
        outcome = REQUEST
        label = f"Request — in transit to {destination}" if in_transit else "Request"
    elif in_transit:
        outcome = IN_TRANSIT
        label = f"In transit to {destination}"
    else:
        outcome = CHECKED_IN
        label = "Checked in"

    return {
        "index": index,
        "barcode": checked_in.get("barcode") or barcode,
        "outcome": outcome,
        "label": label,
        "status": status,
        "location": (checked_in.get("location") or {}).get("name", ""),
        "in_transit_destination": destination if in_transit else "",
        "pieces": _pieces(slip_item.get("numberOfPieces")),
        "title": checked_in.get("title") or slip_item.get("title", ""),
        "call_number": _join(
            slip_item.get("callNumberPrefix"),
            slip_item.get("callNumber") or checked_in.get("callNumber"),
            slip_item.get("callNumberSuffix"),
        ),
        "enumeration": _join(
            slip_item.get("volume"),
            slip_item.get("enumeration"),
            slip_item.get("chronology"),
        ),
        "pickup_service_point": request.get("servicePointPickup", ""),
        "message": _check_in_notes(item),
        "folio_link": "",
        "request": has_request,
        "in_transit": in_transit,
    }


def _row_from_item(
    index: int, barcode: str, item: dict, outcome: str, message: str
) -> dict:
    """A row for an item that was not checked in, described from the lookup."""
    call_number = item.get("effectiveCallNumberComponents") or {}
    row = _row(index, barcode, outcome, message)
    row.update(
        {
            "label": (
                "Skipped — needs manual check-in" if outcome == SKIPPED else message
            ),
            "status": (item.get("status") or {}).get("name", ""),
            "location": (item.get("effectiveLocation") or {}).get("name", ""),
            "pieces": _pieces(item.get("numberOfPieces")),
            "title": item.get("title", ""),
            "call_number": _join(
                call_number.get("prefix"),
                call_number.get("callNumber"),
                call_number.get("suffix"),
            ),
            "enumeration": _join(
                item.get("volume"), item.get("enumeration"), item.get("chronology")
            ),
            "message": _join(message, _check_in_notes(item), separator="; "),
        }
    )
    return row


def _row(index: int, barcode: str, outcome: str, message: str) -> dict:
    return {
        "index": index,
        "barcode": barcode,
        "outcome": outcome,
        "label": message,
        "status": "",
        "location": "",
        "in_transit_destination": "",
        "pieces": "",
        "title": "",
        "call_number": "",
        "enumeration": "",
        "pickup_service_point": "",
        "message": message,
        "folio_link": "",
        "request": False,
        "in_transit": False,
    }


def _write(fo, row: dict) -> None:
    fo.write(json.dumps(row) + "\n")
    fo.flush()


def _cql_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def _join(*parts, separator: str = " ") -> str:
    return separator.join(str(part) for part in parts if part)


def _pieces(value) -> str:
    """Shown only for multi-piece items; blank means one piece."""
    try:
        pieces = int(value)
    except (TypeError, ValueError):
        return ""
    return str(pieces) if pieces > 1 else ""


def _check_in_notes(item: dict) -> str:
    return "; ".join(
        note["note"]
        for note in item.get("circulationNotes") or []
        if note.get("noteType") == "Check in" and note.get("note")
    )


def _message(error: Exception) -> str:
    """FOLIO's own message for an error response, e.g. a 422's ``errors[0].message``."""
    response = getattr(error, "response", None)
    if response is not None:
        try:
            errors = response.json().get("errors") or []
            if errors and errors[0].get("message"):
                return errors[0]["message"]
        except Exception:  # noqa: S110 - falls through to the status line below
            pass
        return f"HTTP {response.status_code}: {response.text[:200]}"
    return str(error) or type(error).__name__


EMAIL_TEMPLATE = Template(
    """
<h2>Bulk check-in report for {{ meta.file_name }}</h2>
<p>
  Checked in by {{ meta.sunid }} at {{ meta.service_point_name }}.
  {% if meta.clear_temporary_location %}Temporary locations cleared before check-in.{% endif %}
  <a href="{{ report_url }}">View the full report</a>.
</p>
<ul>
  <li>Total barcodes processed: {{ summary.total }}</li>
  <li>Checked in successfully: {{ summary.checked_in }}</li>
  <li>With an error response: {{ summary.errors }}</li>
  <li>Skipped, needing manual check-in: {{ summary.skipped }}</li>
  {% if summary.not_processed %}
  <li>Not processed (FOLIO session expired): {{ summary.not_processed }}</li>
  {% endif %}
  <li>With requests: {{ summary.requests }}</li>
  <li>In transit: {{ summary.in_transit }}</li>
</ul>
"""
)


def email_report(run_id: str) -> None:
    summary = summarize(read_rows(run_id))
    meta = read_meta(run_id)
    if meta is None:
        # setup failed, so there is no report to list; the developers still hear of it.
        meta = {}
    else:
        meta.update({"finished": datetime.now(timezone.utc).isoformat(), **summary})
        write_meta(run_id, meta)

    to_addresses = [*meta.get("report_emails", []), Variable.get("EMAIL_DEVS")]
    send_email_with_server_name(
        to=to_addresses,
        subject=f"Bulk check-in report for {meta.get('file_name', run_id)}",
        html_content=EMAIL_TEMPLATE.render(
            meta=meta,
            summary=summary,
            report_url=plugin_app_url("/bulk_checkin", "report", run_id),
        ),
    )
