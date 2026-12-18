import logging
from datetime import datetime, timezone

import httpx

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, get_current_context, task

from libsys_airflow.plugins.folio.circulation.bulk_checkin import (
    check_in_barcodes,
    email_report,
    write_meta,
)
from libsys_airflow.plugins.shared.folio_client import folio_client_for_user
from libsys_airflow.plugins.shared.user_token import (
    discard_user_token,
    folio_token_from_params,
)

logger = logging.getLogger(__name__)

APP_NAME = "Bulk Check-in"

# A check-in normally answers in about a second. One that takes longer than this is
# reported as timed out for staff to verify, rather than waited on.
FOLIO_TIMEOUT = httpx.Timeout(60.0, connect=10.0)


@dag(
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["folio", "circulation"],
    default_args={
        "email_on_failure": False,
        # A retry would check in again every barcode the failed attempt already had.
        "retries": 0,
    },
)
def bulk_checkin():
    """
    ## Checks in a file of barcodes as the FOLIO user who triggered it
    Triggered by the Bulk Check-in plugin app. Writes its report under
    `/opt/airflow/circ/bulk_checkin/` and emails a link to it.
    """

    @task
    def setup():
        context = get_current_context()
        params = context["params"]
        # Fail here rather than after the report exists with nothing in it.
        folio_token_from_params(params, APP_NAME)
        write_meta(
            context["run_id"],
            {
                "run_id": context["run_id"],
                "file_name": params.get("file_name"),
                "sunid": params.get("sunid"),
                "service_point_id": params["service_point_id"],
                "service_point_name": params.get("service_point_name"),
                "report_emails": params.get("report_emails", []),
                "clear_temporary_location": params.get(
                    "clear_temporary_location", False
                ),
                "total_barcodes": len(params["barcodes"]),
                "started": datetime.now(timezone.utc).isoformat(),
            },
        )

    @task
    def check_in():
        context = get_current_context()
        params = context["params"]
        token = folio_token_from_params(params, APP_NAME)
        # One connection for the whole file, rather than one per call.
        with folio_client_for_user(token, timeout=FOLIO_TIMEOUT) as folio_client:
            check_in_barcodes(
                folio_client,
                context["run_id"],
                params["barcodes"],
                params["service_point_id"],
                params.get("clear_temporary_location", False),
            )

    @task(trigger_rule="all_done")
    def send_report():
        email_report(get_current_context()["run_id"])

    @task(trigger_rule="all_done")
    def discard_folio_token():
        """Runs however the rest of the run ended, so no token is left behind."""
        key = get_current_context()["params"].get("folio_token_key")
        if key:
            discard_user_token(key)

    checked_in = check_in()
    reported = send_report()
    # Airflow takes a run's state from its leaves. discard_folio_token always succeeds,
    # so this is the leaf that fails the run when the check-ins or the email did.
    finished = EmptyOperator(task_id="finished")

    setup() >> checked_in >> reported
    [checked_in, reported] >> finished
    reported >> discard_folio_token()


bulk_checkin()
