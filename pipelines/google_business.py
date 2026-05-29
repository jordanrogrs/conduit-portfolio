# pipelines/google_business.py
import dlt
import requests
from datetime import date, datetime, timedelta, timezone

from dlt.destinations.adapters import bigquery_adapter

from config import SourceAccount, get_destination
from credentials import resolve
from pipelines.google_auth import get_access_token
from pipelines.date_utils import parse_date, parse_timestamp

METRICS = [
    "BUSINESS_IMPRESSIONS_DESKTOP_MAPS",
    "BUSINESS_IMPRESSIONS_DESKTOP_SEARCH",
    "BUSINESS_IMPRESSIONS_MOBILE_MAPS",
    "BUSINESS_IMPRESSIONS_MOBILE_SEARCH",
    "BUSINESS_CONVERSATIONS",
    "BUSINESS_DIRECTION_REQUESTS",
    "CALL_CLICKS",
    "WEBSITE_CLICKS",
    "BUSINESS_BOOKINGS",
    "BUSINESS_FOOD_ORDERS",
    "BUSINESS_FOOD_MENU_CLICKS"
]


@dlt.resource(
    write_disposition="merge",
    primary_key=["client_id", "location_id", "date", "metric"],
)
def business_performance(account: SourceAccount, access_token: str, start_date: date | None = None, end_date: date | None = None):
    if end_date is None:
        end_date = date.today() - timedelta(days=1)
    if start_date is None:
        start_date = end_date - timedelta(days=89)

    location = "/".join(str(account.platform_account_id).split("/")[-2:])
    url = f"https://businessprofileperformance.googleapis.com/v1/{location}:fetchMultiDailyMetricsTimeSeries"
    headers={"Authorization": f"Bearer {access_token}"}
    params={
            "dailyRange.startDate.year": start_date.year,
            "dailyRange.startDate.month": start_date.month,
            "dailyRange.startDate.day": start_date.day,
            "dailyRange.endDate.year": end_date.year,
            "dailyRange.endDate.month": end_date.month,
            "dailyRange.endDate.day": end_date.day,
            "dailyMetrics": METRICS,
    }
    
    response = requests.get(url, headers=headers, params=params)
    if not response.ok:
            print("Business Performance API request failed")
            print("Status:", response.status_code)
            print("URL:", response.url)
            print("Response:", response.text)
            response.raise_for_status()

    for wrapper in response.json().get("multiDailyMetricTimeSeries", []):
        for series in wrapper.get("dailyMetricTimeSeries", []):
            metric = series.get("dailyMetric")
            for dated_value in series.get("timeSeries", {}).get("datedValues", []):
                d = dated_value["date"]
                yield {
                    "client_id": account.client_id,
                    "location_id": account.location_id,
                    "date": parse_date(d),
                    "metric": metric,
                    "value": int(dated_value.get("value") or 0),
                }


@dlt.resource(
        write_disposition="merge",
        primary_key=["client_id", "location_id", "review_id"],
)
def business_reviews(account: SourceAccount, access_token: str):
    url = f"https://mybusiness.googleapis.com/v4/{account.platform_account_id}/reviews"
    headers = {"Authorization": f"Bearer {access_token}"}
    params = {"pageSize": 200}

    while True:
        response = requests.get(url, headers=headers, params=params)
        if not response.ok:
            print("Business Reviews API request failed")
            print("Status:", response.status_code)
            print("URL:", response.url)
            print("Response:", response.text)
            response.raise_for_status()
            
        data = response.json()

        for review in data.get("reviews", []):
            yield {
                "client_id": account.client_id,
                "location_id": account.location_id,
                "review_id": review["reviewId"],
                "reviewer_name": review["reviewer"]["displayName"],
                "star_rating": review["starRating"],
                "comment": review.get("comment"),
                "create_time": parse_timestamp(review["createTime"]),
                "update_time": parse_timestamp(review["updateTime"]),
                "reply_comment": review.get("reviewReply", {}).get("comment"),
                "reply_update_time": parse_timestamp(review.get("reviewReply", {}).get("updateTime")),
            }

        next_page_token = data.get("nextPageToken")
        if not next_page_token:
            break
        params["pageToken"] = next_page_token


def run_pipeline(account: SourceAccount, start_date: date | None = None, end_date: date | None = None):
    credentials = resolve(account.credentials_ref)
    access_token = get_access_token(credentials)

    pipeline = dlt.pipeline(
        pipeline_name=account.pipeline_name,
        destination=get_destination(),
        dataset_name="raw",
    )

    return pipeline.run([
        bigquery_adapter(
            business_performance(account, access_token, start_date=start_date, end_date=end_date),
            partition="date",
            cluster=["client_id", "location_id"],
            table_description="Google Business Profile daily metric performance (impressions, calls, directions, website clicks, etc.) by date and metric type. Raw ingestion for dbt transformation.",
        ),
        bigquery_adapter(
            business_reviews(account, access_token),
            partition="create_time",
            cluster=["client_id", "location_id"],
            table_description="Google Business Profile customer reviews including star rating, comment, and owner reply. Raw ingestion for dbt transformation.",
        ),
    ])