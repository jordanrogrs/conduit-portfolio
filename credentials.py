# credentials.py
import os

from dotenv import load_dotenv

load_dotenv()


def resolve(credentials_ref: str) -> dict[str, str]:
    parts = credentials_ref.strip("/").split("/")
    prefix = "_".join(parts[1:]).upper() # drop "secrets", e.g. -> GOOGLE_OAUTH_TOKEN

    credentials = {}
    for key, value in os.environ.items():
        if key.startswith(prefix + "_"):
            field = key[len(prefix) + 1:].lower()
            credentials[field] = value

    if not credentials:
        raise ValueError(
            f"No credentials found for '{credentials_ref}' - "
            f"expected env vars prefixed with {prefix}_"
        )
    
    return credentials