# pipelines/meta_auth.py

def get_access_token(credentials: dict) -> str:
    return credentials["access_token"]