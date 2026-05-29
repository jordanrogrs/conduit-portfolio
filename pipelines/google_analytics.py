# pipelines/google_analytics.py
import dlt
import requests

from datetime import date, timedelta

from dlt.destinations.adapters import bigquery_adapter

from config import SourceAccount, get_destination
from credentials import resolve
from pipelines.google_auth import get_access_token
from pipelines.date_utils import parse_date


DIMENSIONS = [
    "date",
    "sessionSource",
    "sessionMedium",
    "sessionCampaignName",
    "deviceCategory",
    "country",
    "landingPage",
]

METRICS = [
    "sessions",
    "totalUsers",
    "newUsers",
    "bounceRate",
    "averageSessionDuration",
    "conversions",
    "screenPageViews",
]


@dlt.resource(
    write_disposition="merge",
    primary_key=[
        "client_id", "location_id", "date",
        "session_source", "session_medium", "session_campaign_name",
        "device_category", "country", "landing_page",
    ],
)
def ga4_sessions(account: SourceAccount, access_token: str, start_date: date | None = None, end_date: date | None = None):
    if end_date is None:
        end_date = date.today() - timedelta(days=1)
    if start_date is None:
        start_date = end_date - timedelta(days=89)

    url = f"https://analyticsdata.googleapis.com/v1beta/properties/{account.platform_account_id}:runReport"
    headers = {"Authorization": f"Bearer {access_token}"}
    limit = 100_000
    offset = 0

    while True:
        response = requests.post(
            url,
            headers=headers,
            json={
                "dateRanges": [{"startDate": start_date.isoformat(), "endDate": end_date.isoformat()}],
                "dimensions": [{"name": d} for d in DIMENSIONS],
                "metrics": [{"name": m} for m in METRICS],
                "limit": limit,
                "offset": offset,
            },
        )
        if not response.ok:
            print("Analytics Data API request failed")
            print("Status:", response.status_code)
            print("URL:", response.url)
            print("Response:", response.text)
            response.raise_for_status()

        data = response.json()

        dim_names = [dh["name"] for dh in data["dimensionHeaders"]]
        met_names = [mh["name"] for mh in data["metricHeaders"]]

        for row in data.get("rows", []):
            dims = {dim_names[i]: v["value"] for i, v in enumerate(row["dimensionValues"])}
            mets = {met_names[i]: v["value"] for i, v in enumerate(row["metricValues"])}

            d = dims["date"]
            yield {
                "client_id": account.client_id,
                "location_id": account.location_id,
                "date": parse_date(d),
                "session_source": dims["sessionSource"],
                "session_medium": dims["sessionMedium"],
                "session_campaign_name": dims["sessionCampaignName"],
                "device_category": dims["deviceCategory"],
                "country": dims["country"],
                "landing_page": dims["landingPage"],
                "sessions": int(mets["sessions"]),
                "total_users": int(mets["totalUsers"]),
                "new_users": int(mets["newUsers"]),
                "bounce_rate": float(mets["bounceRate"]),
                "avg_session_duration": float(mets["averageSessionDuration"]),
                "conversions": int(mets["conversions"]),
                "screen_page_views": int(mets["screenPageViews"]),
            }

        offset += limit
        if offset >= data.get("rowCount", 0):
            break


def run_pipeline(account: SourceAccount, start_date: date | None = None, end_date: date | None = None):
    credentials = resolve(account.credentials_ref)
    access_token = get_access_token(credentials)

    pipeline = dlt.pipeline(
        pipeline_name=account.pipeline_name,
        destination=get_destination(),
        dataset_name="raw",
    )

    return pipeline.run(
        bigquery_adapter(
            ga4_sessions(account, access_token, start_date=start_date, end_date=end_date),
            partition="date",
            cluster=["client_id", "location_id"],
            table_description="Google Analytics 4 session data by date, source/medium, campaign, device, country, and landing page. Raw ingestion for dbt transformation.",
        )
    )