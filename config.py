# config.py
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import dlt
import yaml

_DUCKDB_PATH = "conduit.duckdb"

@dataclass
class SourceAccount:
    id: int
    client_id: int
    location_id: int
    source: str
    platform_account_id: str
    coverage: Literal["single", "shared"]
    status: Literal["active", "migrating", "inactive"]
    effective_from: str | None
    effective_to: str | None
    replaced_by_id: int | None
    credentials_ref: str
    sync_frequency: str
    notes: str | None

    @property
    def pipeline_name(self) -> str:
        return f"{self.source}_{self.client_id}_{self.location_id}_{self.id}"

def load_source_accounts(path: Path | str = "source_accounts.yaml") -> list[SourceAccount]:
    with open(path) as f:
        data = yaml.safe_load(f)
    return [SourceAccount(**row) for row in data["source_accounts"]]

def get_active_accounts(
        accounts: list[SourceAccount],
        client_id: int | None = None,
        source: str | None = None,
) -> list[SourceAccount]:
    return [
        a for a in accounts
        if a.status in ("active", "migrating")
        and (source is None or a.source == source)
        and (client_id is None or a.client_id == client_id)
    ]


def get_destination():
    if os.getenv("DESTINATION") == "bigquery":
        return dlt.destinations.bigquery()
    return dlt.destinations.duckdb(_DUCKDB_PATH)