# pipelines/go_high_level.py
import dlt
import requests
from datetime import date

from dlt.destinations.adapters import bigquery_adapter

from config import SourceAccount, get_destination
from credentials import resolve
from pipelines.ghl_auth import get_company_token, get_location_token
from pipelines.date_utils import parse_timestamp


_CONTACTS_COLUMNS = {
    "client_id":               {"data_type": "bigint",    "nullable": False},
    "location_id":             {"data_type": "bigint",    "nullable": False},
    "contact_id":              {"data_type": "text",      "nullable": False},
    "first_name":              {"data_type": "text"},
    "last_name":               {"data_type": "text"},
    "email":                   {"data_type": "text"},
    "additional_emails":       {"data_type": "json"},
    "phone":                   {"data_type": "text"},
    "phone_label":             {"data_type": "text"},
    "additional_phones":       {"data_type": "json"},
    "address":                 {"data_type": "text"},
    "city":                    {"data_type": "text"},
    "state":                   {"data_type": "text"},
    "postal_code":             {"data_type": "text"},
    "country":                 {"data_type": "text"},
    "company_name":            {"data_type": "text"},
    "business_name":           {"data_type": "text"},
    "business_id":             {"data_type": "text"},
    "website":                 {"data_type": "text"},
    "source":                  {"data_type": "text"},
    "type":                    {"data_type": "text"},
    "assigned_to":             {"data_type": "text"},
    "followers":               {"data_type": "json"},
    "dnd":                     {"data_type": "bool"},
    "valid_email":             {"data_type": "bool"},
    "date_of_birth":           {"data_type": "text"},
    "tags":                    {"data_type": "json"},
    "custom_fields":           {"data_type": "json"},
    "attribution_source":      {"data_type": "json"},
    "last_attribution_source": {"data_type": "json"},
    "created_at":              {"data_type": "timestamp"},
    "updated_at":              {"data_type": "timestamp"},
}

_FORM_SUBMISSIONS_COLUMNS = {
    "client_id":     {"data_type": "bigint", "nullable": False},
    "location_id":   {"data_type": "bigint", "nullable": False},
    "submission_id": {"data_type": "text",   "nullable": False},
    "form_id":       {"data_type": "text"},
    "form_name":     {"data_type": "text"},
    "contact_id":    {"data_type": "text"},
    "email":         {"data_type": "text"},
    "others":        {"data_type": "json"},
    "created_at":    {"data_type": "timestamp"},
}


@dlt.resource(
    name="ghl_contacts",
    write_disposition="merge",
    primary_key=["client_id", "location_id", "contact_id"],
    columns=_CONTACTS_COLUMNS,
)
def contacts(account: SourceAccount, token: str):
    url = "https://services.leadconnectorhq.com/contacts/search"
    headers = {
        "Authorization": f"Bearer {token}",
        "Version": "2021-07-28",
    }
    page = 1
    page_limit = 500
    fetched = 0

    while True:
        response = requests.post(
            url,
            headers=headers,
            json={
                "locationId": account.platform_account_id,
                "page": page,
                "pageLimit": page_limit,
            },
        )
        if not response.ok:
            print("GHL Contacts Search API request failed")
            print("Status:", response.status_code)
            print("URL:", response.url)
            print("Response:", response.text)
            response.raise_for_status()

        data = response.json()

        batch = data.get("contacts", [])
        for contact in batch:
            yield {
                "client_id": account.client_id,
                "location_id": account.location_id,
                "contact_id": contact["id"],
                "first_name": contact.get("firstNameLowerCase"),
                "last_name": contact.get("lastNameLowerCase"),
                "email": contact.get("email"),
                "additional_emails": contact.get("additionalEmails", []),
                "phone": contact.get("phone"),
                "phone_label": contact.get("phoneLabel"),
                "additional_phones": contact.get("additionalPhones", []),
                "address": contact.get("address"),
                "city": contact.get("city"),
                "state": contact.get("state"),
                "postal_code": contact.get("postalCode"),
                "country": contact.get("country"),
                "company_name": contact.get("companyName"),
                "business_name": contact.get("businessName"),
                "business_id": contact.get("businessId"),
                "website": contact.get("website"),
                "source": contact.get("source"),
                "type": contact.get("type"),
                "assigned_to": contact.get("assignedTo"),
                "followers": contact.get("followers", []),
                "dnd": contact.get("dnd"),
                "valid_email": contact.get("validEmail"),
                "date_of_birth": contact.get("dateOfBirth"),
                "tags": contact.get("tags", []),
                "custom_fields": contact.get("customFields", []),
                "attribution_source": contact.get("attributionSource"),
                "last_attribution_source": contact.get("lastAttributionSource"),
                "created_at": parse_timestamp(contact.get("dateAdded")),
                "updated_at": parse_timestamp(contact.get("dateUpdated")),
            }

        fetched += len(batch)
        if fetched >= data.get("total", 0) or not batch:
            break
        page += 1


@dlt.resource(
    name="ghl_form_submissions",
    write_disposition="merge",
    primary_key=["client_id", "location_id", "submission_id"],
    columns=_FORM_SUBMISSIONS_COLUMNS,
)
def form_submissions(account: SourceAccount, token: str):
    url = "https://services.leadconnectorhq.com/forms/submissions"
    headers = {
        "Authorization": f"Bearer {token}",
        "Version": "2021-04-15",
    }
    page = 1
    page_limit = 100

    while True:
        params = {
            "locationId": account.platform_account_id, 
            "limit": page_limit,
            "page": page,
        }

        response = requests.get(url, headers=headers, params=params)
        response.raise_for_status()
        data = response.json()

        for submission in data.get("submissions", []):
            yield {
                "client_id": account.client_id,
                "location_id": account.location_id,
                "submission_id": submission["id"],
                "form_id": submission.get("formId"),
                "form_name": submission.get("name"),
                "contact_id": submission.get("contactId"),
                "email": submission.get("email"),
                "others": submission.get("others"),
                "created_at": parse_timestamp(submission.get("createdAt")),
            }

        if not data.get("meta", {}).get("nextPage"):
            break
        
        page += 1


def run_pipeline(account: SourceAccount, start_date: date | None = None, end_date: date | None = None):
    if not account.platform_account_id:
        raise ValueError(f"platform_account_id is required for {account.pipeline_name}")
    
    credentials = resolve(account.credentials_ref)
    company_token = get_company_token(credentials)
    token = get_location_token(company_token["access_token"], company_token["company_id"], account.platform_account_id)

    pipeline = dlt.pipeline(
        pipeline_name=account.pipeline_name,
        destination=get_destination(),
        dataset_name="raw",
    )

    return pipeline.run([
        bigquery_adapter(
            contacts(account, token),
            partition="created_at",
            cluster=["client_id", "location_id"],
            table_description="GoHighLevel CRM contacts with all associated fields, custom fields, and attribution data. Raw ingestion for dbt transformation.",
        ),
        bigquery_adapter(
            form_submissions(account, token),
            partition="created_at",
            cluster=["client_id", "location_id"],
            table_description="GoHighLevel form submission records including contact association and form metadata. Raw ingestion for dbt transformation.",
        ),
    ])
