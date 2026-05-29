# tmp_ghl_code.py

import os
import json
import requests
from dotenv import load_dotenv

load_dotenv()

code = os.environ["GOHIGHLEVEL_OAUTH_TOKEN_WEO_CODE"]

response = requests.post(
    "https://services.leadconnectorhq.com/oauth/token",
    headers={
        "Accept": "application/json",
        "Content-Type": "application/x-www-form-urlencoded",
    },
    data={
        "client_id": os.environ["GOHIGHLEVEL_OAUTH_TOKEN_CLIENT_ID"],
        "client_secret": os.environ["GOHIGHLEVEL_OAUTH_TOKEN_CLIENT_SECRET"],
        "grant_type": "authorization_code",
        "code": code,
        "user_type": "Company",
    },
)

print("Status:", response.status_code)
print(json.dumps(response.json(), indent=2))

response.raise_for_status()