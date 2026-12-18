"""
The Bulk Check-in app: checks in a file of barcodes in FOLIO as the signed-in user.

The form is built from the user's own FOLIO record, read with their token, so it offers
only the service points FOLIO assigns them. Submitting triggers the ``bulk_checkin`` DAG
with a freshly minted token and sends the browser to the run's report, which fills in as
the run appends to it.
"""

import csv
import io
import logging
import pathlib

from typing import Annotated
from urllib.parse import quote

from airflow.api_fastapi.core_api.security import GetUserDep
from airflow.sdk import Variable
from airflow_client.client import DagRunApi, TriggerDAGRunPostBody
from fastapi import Depends, FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import JSONResponse, Response

from libsys_airflow.plugins.folio.circulation.bulk_checkin import (
    MAX_BARCODES,
    parse_barcodes,
    read_meta,
    read_rows,
    report_paths,
    saved_reports,
    summarize,
)
from libsys_airflow.plugins.shared.airflow_api_client import api_client
from libsys_airflow.plugins.shared.auth import (
    current_access_token,
    fresh_access_token,
    require_view_access,
)
from libsys_airflow.plugins.shared.csrf import CSRFCookieMiddleware, csrf_protect
from libsys_airflow.plugins.shared.folio_client import (
    UserTokenUnusable,
    folio_client_for_user,
    token_user_id,
)
from libsys_airflow.plugins.shared.login_redirect import (
    install_login_redirect,
    login_redirect_response,
)
from libsys_airflow.plugins.shared.user_token import store_user_token
from libsys_airflow.plugins.shared.utils import (
    plugin_templates,
    redirect_with_query_params as _redirect,
)

logger = logging.getLogger(__name__)

DAG_ID = "bulk_checkin"
REPORT_EMAILS_VARIABLE = "BULK_CHECKIN_REPORT_EMAILS"
ACTIVE_STATES = {"queued", "running"}

CSV_COLUMNS = [
    ("index", "#"),
    ("barcode", "Barcode"),
    ("label", "Outcome"),
    ("status", "Status"),
    ("location", "Location"),
    ("in_transit_destination", "In-transit destination"),
    ("pieces", "Pieces"),
    ("title", "Title"),
    ("call_number", "Call number"),
    ("enumeration", "Enumeration"),
    ("pickup_service_point", "Pickup service point"),
    ("message", "Message"),
    ("folio_link", "FOLIO link"),
]

app = FastAPI(
    openapi_url=None,
    dependencies=[Depends(require_view_access("Bulk Check-in"))],
)
install_login_redirect(app)
app.add_middleware(CSRFCookieMiddleware)

templates = plugin_templates(pathlib.Path(__file__).resolve().parent, "bulk_checkin")


class ProfileUnavailable(Exception):
    """The form cannot be built for this user; the message says why, for them."""


def folio_profile(token: str | None) -> dict:
    """The user's FOLIO name and assigned service points, read as them."""
    if not token:
        raise ProfileUnavailable(
            "Bulk Check-in acts in FOLIO as you, which needs a Keycloak sign-in."
        )
    try:
        user_id = token_user_id(token)
    except Exception as error:
        raise ProfileUnavailable(f"Your sign-in could not be read: {error}") from error
    if not user_id:
        raise ProfileUnavailable(
            "Your sign-in carries no FOLIO user ID, so Bulk Check-in cannot act as you "
            "in FOLIO. Ask the libsys developers to check your FOLIO account."
        )

    try:
        with folio_client_for_user(token) as folio:
            user = folio.folio_get(f"/users/{user_id}")
            assignments = folio.folio_get(
                "/service-points-users",
                key="servicePointsUsers",
                query_params={"query": f'userId=="{user_id}"'},
            )
            assignment = assignments[0] if assignments else {}
            ids = assignment.get("servicePointsIds") or []
            service_points = []
            if ids:
                service_points = folio.folio_get(
                    "/service-points",
                    key="servicepoints",
                    query_params={
                        "query": "id==(" + " or ".join(ids) + ")",
                        "limit": len(ids),
                    },
                )
    except UserTokenUnusable as error:
        raise ProfileUnavailable(
            "Your FOLIO session has expired. Reload the page to sign in again."
        ) from error
    except Exception as error:
        logger.warning("Could not read the user's FOLIO profile", exc_info=True)
        raise ProfileUnavailable(
            f"Could not read your FOLIO account: {error}"
        ) from error

    if not service_points:
        raise ProfileUnavailable(
            "FOLIO assigns you no service points, so there is nowhere to check items in."
        )

    personal = user.get("personal") or {}
    return {
        "name": " ".join(
            part
            for part in (
                personal.get("preferredFirstName") or personal.get("firstName"),
                personal.get("lastName"),
            )
            if part
        )
        or user.get("username", ""),
        "email": personal.get("email") or "",
        "service_points": sorted(
            ({"id": sp["id"], "name": sp["name"]} for sp in service_points),
            key=lambda sp: sp["name"],
        ),
        "default_service_point_id": assignment.get("defaultServicePointId"),
    }


def report_emails() -> list[str]:
    return Variable.get(REPORT_EMAILS_VARIABLE, default=[], deserialize_json=True)


def dag_run_state(run_id: str) -> str | None:
    """The run's state, or None if Airflow does not know it (or cannot be asked)."""
    try:
        with api_client() as airflow_api_client:
            dag_run = DagRunApi(airflow_api_client).get_dag_run(DAG_ID, run_id)
            return dag_run.state.value
    except Exception:
        logger.info(f"No state for {DAG_ID} run {run_id}", exc_info=True)
        return None


def _form(
    request: Request,
    token: str | None,
    message: str | None = None,
    renewed: bool = False,
):
    context: dict = {
        "message": message,
        "renewed": renewed,
        "max_barcodes": MAX_BARCODES,
        "reports": saved_reports(),
    }
    try:
        context["profile"] = folio_profile(token)
        context["report_emails"] = report_emails()
    except ProfileUnavailable as error:
        context["profile_error"] = str(error)
    return templates.TemplateResponse(request, "index.html", context)


def _trigger(conf: dict) -> str:
    with api_client() as airflow_api_client:
        response = DagRunApi(airflow_api_client).trigger_dag_run(
            DAG_ID, TriggerDAGRunPostBody(conf=conf)
        )
    return response.dag_run_id


def _report_files(run_id: str):
    try:
        return report_paths(run_id)
    except ValueError:
        raise HTTPException(404, "Report not found") from None


@app.get("/")
def bulk_checkin_home(request: Request, user: GetUserDep, renewed: bool = False):
    return _form(request, current_access_token(user), renewed=renewed)


@app.post("/checkin", dependencies=[Depends(csrf_protect)])
def run_bulk_checkin(
    request: Request,
    user: GetUserDep,
    service_point_id: Annotated[str, Form()] = "",
    selected_emails: Annotated[list[str] | None, Form()] = None,
    clear_temporary_location: Annotated[bool, Form()] = False,
    upload_barcodes: Annotated[UploadFile | None, File()] = None,
):
    token = current_access_token(user)
    try:
        profile = folio_profile(token)
    except ProfileUnavailable:
        return _form(request, token)

    # FOLIO does not check this on check-in, so a form edited to name some other
    # service point would otherwise be honored.
    service_point = next(
        (sp for sp in profile["service_points"] if sp["id"] == service_point_id), None
    )
    if service_point is None:
        return _form(request, token, "Choose one of your service points.")

    if upload_barcodes is None or not upload_barcodes.filename:
        return _form(request, token, "Choose a file of barcodes to check in.")
    try:
        barcodes = parse_barcodes(upload_barcodes.file.read().decode("utf-8-sig"))
    except UnicodeDecodeError:
        return _form(request, token, "The barcode file must be plain text or CSV.")
    if not barcodes:
        return _form(request, token, "The barcode file has no barcodes in it.")
    if len(barcodes) > MAX_BARCODES:
        return _form(
            request,
            token,
            f"The barcode file has {len(barcodes):,} barcodes; the limit is "
            f"{MAX_BARCODES:,}.",
        )

    allowed = report_emails()
    emails = [email for email in selected_emails or [] if email in allowed]
    # The person submitting always gets a copy.
    if profile["email"] and profile["email"] not in emails:
        emails.insert(0, profile["email"])

    # The session's token may be about to expire; the run gets one with a full lifetime.
    run_token = fresh_access_token(request, user)
    if not run_token:
        # Keycloak has ended the session. A redirect rather than a page, so the user
        # comes back to a form they can reload without resubmitting this POST.
        # root_path is the mount prefix, as plugin_nav_current relies on too.
        home = f"{request.scope.get('root_path', '')}/?renewed=1"
        return login_redirect_response(home, status_code=303)

    # Only the key goes in the conf: any signed-in user can read a run's details.
    folio_token_key = store_user_token(run_token.access_token)
    try:
        run_id = _trigger(
            {
                "barcodes": barcodes,
                "service_point_id": service_point["id"],
                "service_point_name": service_point["name"],
                "clear_temporary_location": clear_temporary_location,
                "report_emails": emails,
                "sunid": user.get_name(),
                "file_name": upload_barcodes.filename,
                "folio_token_key": folio_token_key,
            }
        )
    except Exception as error:
        from airflow.models import Variable as VariableModel

        VariableModel.delete(folio_token_key)
        logger.error(f"Failed to trigger {DAG_ID}: {error}")
        return run_token.keep_in_browser(
            request, _form(request, token, f"Could not start the check-in: {error}")
        )

    return run_token.keep_in_browser(
        request, _redirect(f"report/{quote(run_id, safe='')}")
    )


@app.get("/report/{run_id}")
def bulk_checkin_report(request: Request, run_id: str):
    _report_files(run_id)
    meta = read_meta(run_id)
    state = dag_run_state(run_id)
    if meta is None and state is None:
        raise HTTPException(404, "Report not found")

    rows = read_rows(run_id)
    return templates.TemplateResponse(
        request,
        "report.html",
        {
            "run_id": run_id,
            "meta": meta or {},
            "rows": rows,
            "summary": summarize(rows),
            "state": state,
            "active": state in ACTIVE_STATES,
        },
    )


@app.get("/report/{run_id}/progress")
def bulk_checkin_progress(run_id: str):
    _report_files(run_id)
    meta = read_meta(run_id) or {}
    return JSONResponse(
        {
            "processed": len(read_rows(run_id)),
            "total": meta.get("total_barcodes"),
            "state": dag_run_state(run_id),
        }
    )


@app.get("/report/{run_id}/download")
def bulk_checkin_download(run_id: str):
    _report_files(run_id)
    rows = read_rows(run_id)
    if not rows:
        raise HTTPException(404, "Report not found")

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([heading for _, heading in CSV_COLUMNS])
    for row in rows:
        writer.writerow([row.get(key, "") for key, _ in CSV_COLUMNS])

    file_name = "".join(c if c.isalnum() or c in "-_" else "_" for c in run_id)
    return Response(
        output.getvalue(),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment;filename=bulk_checkin_{file_name}.csv"
        },
    )
