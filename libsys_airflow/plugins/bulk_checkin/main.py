from airflow.plugins_manager import AirflowPlugin

from libsys_airflow.plugins.bulk_checkin.bulk_checkin_view import app

bulk_checkin_app = {
    "app": app,
    "url_prefix": "/bulk_checkin",
    "name": "Bulk Check-in",
}

bulk_checkin_view = {
    "name": "Bulk Check-in",
    "category": "FOLIO",
    "href": "/bulk_checkin/",
}


class BulkCheckinPlugin(AirflowPlugin):
    name = "Bulk Check-in"
    fastapi_apps = [bulk_checkin_app]
    external_views = [bulk_checkin_view]
