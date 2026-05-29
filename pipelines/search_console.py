# pipelines/search_console.py
import dlt
import requests
from datetime import date, timedelta
from urllib.parse import quote

from dlt.destinations.adapters import bigquery_adapter

from config import SourceAccount, get_destination
from credentials import resolve
from pipelines.google_auth import get_access_token
from pipelines.date_utils import parse_date

DIMENSIONS = [
    "date",
    "query",
    "page",
    "device",
    "country",
]

@dlt.resource(
    write_disposition="merge",
    primary_key=["client_id", "location_id", "date", "query", "page", "device", "country"],
)
def search_console(account: SourceAccount, access_token: str, start_date: date | None = None, end_date: date | None = None):
    if end_date is None:
        end_date = date.today() - timedelta(days=3)
    if start_date is None:
        start_date = end_date - timedelta(days=89)

    site_url = quote(str(account.platform_account_id))

    url = f"https://www.googleapis.com/webmasters/v3/sites/{site_url}/searchAnalytics/query"
    headers = {"Authorization": f"Bearer {access_token}"}

    start_row = 0

    while True:
        response = requests.post(
            url,
            headers=headers,
            json={
                "startDate": start_date.isoformat(),
                "endDate": end_date.isoformat(),
                "dimensions": DIMENSIONS,
                "rowLimit": 25000,
                "startRow": start_row,
            },
        )
        if not response.ok:
            print("Search Console API request failed")
            print("Status:", response.status_code)
            print("URL:", response.url)
            print("Response:", response.text)
            response.raise_for_status()

        rows = response.json().get("rows", [])

        for row in rows:
            date_val, query, page, device, country = row["keys"]
            yield {
                "client_id": account.client_id,
                "location_id": account.location_id,
                "date": parse_date(date_val),
                "query": query,
                "page": page,
                "device": device,
                "country": country,
                "clicks": row["clicks"],
                "impressions": row["impressions"],
                "ctr": row["ctr"],
                "position": row["position"],
            }

        if len(rows) < 25000:
            break
        start_row += 25000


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
            search_console(account, access_token, start_date=start_date, end_date=end_date),
            partition="date",
            cluster=["client_id", "location_id"],
            table_description="Google Search Console query performance by date, query, page, device, and country. Raw ingestion for dbt transformation.",
        )
    )