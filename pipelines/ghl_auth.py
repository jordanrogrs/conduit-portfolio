# pipelines/ghl_auth.py
import json
import requests
from pathlib import Path

TOKEN_CACHE = Path(".ghl_token_cache.json")


def get_company_token(credentials: dict) -> dict:
    refresh_token = credentials["weo_refresh_token"]
    if TOKEN_CACHE.exists():
        cached = json.loads(TOKEN_CACHE.read_text())
        refresh_token = cached.get("refresh_token", refresh_token)

    response = requests.post(
        "https://services.leadconnectorhq.com/oauth/token",
        headers={
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded", 
        },
        data={
            "client_id": credentials["client_id"],
            "client_secret": credentials["client_secret"],
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "user_type": "Company",
        },
    )
    if not response.ok:
            print("GHL Company Access Token request failed")
            print("Status:", response.status_code)
            print("URL:", response.url)
            print("Response:", response.text)
            response.raise_for_status()

    tokens = response.json()

    company_token = {
        "access_token": tokens["access_token"],
        "refresh_token": tokens["refresh_token"],
        "company_id": tokens["companyId"],
        "user_type": tokens["userType"],
    }

    TOKEN_CACHE.write_text(json.dumps(company_token))

    return company_token


def get_location_token(company_token: str, company_id: str, location_id: str) -> str:
    response = requests.post(
        "https://services.leadconnectorhq.com/oauth/locationToken",
        headers={
            "Authorization": f"Bearer {company_token}",
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
            "Version": "2021-07-28",
        },
        data={
            "companyId": company_id,
            "locationId": location_id,
        },
    )
    if not response.ok:
            print("GHL Location Token request failed")
            print("Status:", response.status_code)
            print("URL:", response.url)
            print("Response:", response.text)
            response.raise_for_status()

    return response.json()["access_token"]