# run_logger.py
from datetime import datetime, timezone

import duckdb

LOG_DB = "run_log.duckdb"


def _ensure_table(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS pipeline_runs (
                pipeline_name VARCHAR,
                source VARCHAR,
                client_id INTEGER,
                location_id INTEGER,
                status VARCHAR,
                started_at TIMESTAMPTZ,
                finished_at TIMESTAMPTZ,
                error VARCHAR
            )
        """)
    

def log_run(
        pipeline_name: str,
        source: str,
        client_id: int,
        location_id: int,
        status: str,
        started_at: datetime,
        finished_at: datetime,
        error: str | None = None,
) -> None:
    con = duckdb.connect(LOG_DB)
    _ensure_table(con)
    con.execute(
        """
        INSERT INTO pipeline_runs
            (pipeline_name, source, client_id, location_id, status, started_at, finished_at, error)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [pipeline_name, source, client_id, location_id, status, started_at, finished_at, error],
    )
    con.close()