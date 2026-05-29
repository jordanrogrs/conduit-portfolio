# pipelines/meta_ads.py
import json
import dlt
import requests
from datetime import date, timedelta

from dlt.destinations.adapters import bigquery_adapter

from config import SourceAccount, get_destination
from credentials import resolve
from pipelines.meta_auth import get_access_token
from pipelines.date_utils import parse_date, parse_timestamp


GRAPH_API_VERSION = "v25.0"

FIELDS = [
    # identifiers
    "account_currency",
    "account_id",
    "account_name",
    "campaign_id",
    "campaign_name",
    "adset_id",
    "adset_name",
    "ad_id",
    "ad_name",
    # dates
    "date_start",
    "date_stop",
    "created_time",
    # attributes
    "attribution_setting",
    "buying_type",
    "objective",
    "optimization_goal",
    # scalars (numeric string)
    "clicks",
    "impressions",
    "inline_link_clicks",
    "inline_post_engagement",
    "reach",
    "spend",
    # complex
    "action_values",
    "actions",
    "conversion_values",
    "conversions",
    "objective_results",
    "outbound_clicks",
    "results",
]

_COLUMNS = {
    # internal
    "client_id":                    {"data_type": "bigint",    "nullable": False},
    "location_id":                  {"data_type": "bigint",    "nullable": False},
    # identifiers
    "account_id":                   {"data_type": "text",      "nullable": False},
    "account_currency":             {"data_type": "text"},
    "account_name":                 {"data_type": "text"},
    "campaign_id":                  {"data_type": "text"},
    "campaign_name":                {"data_type": "text"},
    "adset_id":                     {"data_type": "text"},
    "adset_name":                   {"data_type": "text"},
    "ad_id":                        {"data_type": "text",      "nullable": False},
    "ad_name":                      {"data_type": "text"},
    # dates
    "date_start":                   {"data_type": "date",      "nullable": False},
    "date_stop":                    {"data_type": "date"},
    "created_time":                 {"data_type": "timestamp"},
    # attributes
    "attribution_setting":          {"data_type": "text"},
    "buying_type":                  {"data_type": "text"},
    "objective":                    {"data_type": "text"},
    "optimization_goal":            {"data_type": "text"},
    # scalars
    "clicks":                       {"data_type": "bigint"},
    "impressions":                  {"data_type": "bigint"},
    "inline_link_clicks":           {"data_type": "bigint"},
    "inline_post_engagement":       {"data_type": "bigint"},
    "reach":                        {"data_type": "bigint"},
    "spend":                        {"data_type": "double"},
    # json
    "action_values":                {"data_type": "json"},
    "actions":                      {"data_type": "json"},
    "conversion_values":            {"data_type": "json"},
    "conversions":                  {"data_type": "json"},
    "objective_results":            {"data_type": "json"},
    "outbound_clicks":              {"data_type": "json"},
    "results":                      {"data_type": "json"},
}


def _date_chunks(start: date, end: date, chunk_days: int = 30):
    current = start
    while current <= end:
        yield current, min(current + timedelta(days=chunk_days - 1), end)
        current += timedelta(days=chunk_days)


@dlt.resource(
    name="meta_ad_insights",
    write_disposition="merge",
    primary_key=["client_id", "location_id", "account_id", "ad_id", "date_start"],
    columns=_COLUMNS,
)
def ad_insights(account: SourceAccount, access_token: str, start_date: date | None = None, end_date: date | None = None):
    if end_date is None:
        end_date = date.today() - timedelta(days=1)
    if start_date is None:
        start_date = end_date - timedelta(days=89)

    url = f"https://graph.facebook.com/{GRAPH_API_VERSION}/{account.platform_account_id}/insights"

    for chunk_start, chunk_end in _date_chunks(start_date, end_date):
        params = {
            "access_token": access_token,
            "level": "ad",
            "fields": ",".join(FIELDS),
            "time_range": json.dumps({"since": chunk_start.isoformat(), "until": chunk_end.isoformat()}),
            "time_increment": 1,
            "limit": 500,
        }

        while True:
            response = requests.get(url, params=params)
            if not response.ok:
                print("Meta Ads Insights API request failed")
                print("Status:", response.status_code)
                print("Response:", response.text)
                response.raise_for_status()

            data = response.json()

            for row in data.get("data", []):
                yield {
                    "client_id": account.client_id,
                    "location_id": account.location_id,
                    # identifiers
                    "account_id": row.get("account_id"),
                    "account_currency": row.get("account_currency"),
                    "account_name": row.get("account_name"),
                    "campaign_id": row.get("campaign_id"),
                    "campaign_name": row.get("campaign_name"),
                    "adset_id": row.get("adset_id"),
                    "adset_name": row.get("adset_name"),
                    "ad_id": row.get("ad_id"),
                    "ad_name": row.get("ad_name"),
                    # dates
                    "date_start": parse_date(row.get("date_start")),
                    "date_stop": parse_date(row.get("date_stop")),
                    "created_time": parse_timestamp(row.get("created_time")),
                    # attributes
                    "attribution_setting": row.get("attribution_setting"),
                    "buying_type": row.get("buying_type"),
                    "objective": row.get("objective"),
                    "optimization_goal": row.get("optimization_goal"),
                    # scalars
                    "clicks": int(row["clicks"]) if row.get("clicks") else None,
                    "impressions": int(row["impressions"]) if row.get("impressions") else None,
                    "inline_link_clicks": int(row["inline_link_clicks"]) if row.get("inline_link_clicks") else None,
                    "inline_post_engagement": int(row["inline_post_engagement"]) if row.get("inline_post_engagement") else None,
                    "reach": int(row["reach"]) if row.get("reach") else None,
                    "spend": float(row["spend"]) if row.get("spend") else None,
                    # complex
                    "action_values": row.get("action_values"),
                    "actions": row.get("actions"),
                    "conversion_values": row.get("conversion_values"),
                    "conversions": row.get("conversions"),
                    "objective_results": row.get("objective_results"),
                    "outbound_clicks": row.get("outbound_clicks"),
                    "results": row.get("results"),
                }

            paging = data.get("paging", {})
            if not paging.get("next"):
                break
            params["after"] = paging["cursors"]["after"]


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
            ad_insights(account, access_token, start_date=start_date, end_date=end_date),
            partition="date_start",
            cluster=["client_id", "location_id"],
            table_description="Meta (Facebook + Instagram) ad-level daily performance insights. Includes spend, impressions, clicks, actions, and video metrics. Raw ingestion for dbt transformation.",
        )
    )
