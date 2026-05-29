# orchestrator.py
import argparse
from datetime import date, datetime, timezone

from config import load_source_accounts, get_active_accounts
from pipelines.google_business import run_pipeline as run_google_business
from pipelines.search_console import run_pipeline as run_search_console
from pipelines.google_analytics import run_pipeline as run_google_analytics
from pipelines.go_high_level import run_pipeline as run_go_high_level
from pipelines.meta_ads import run_pipeline as run_meta_ads
from run_logger import log_run

RUNNERS = {
    "google_business": run_google_business,
    "search_console": run_search_console,
    "google_analytics": run_google_analytics,
    "go_high_level": run_go_high_level,
    "meta_ads": run_meta_ads,
}

def run(
    source: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
):
    accounts = load_source_accounts()
    active = get_active_accounts(accounts, source=source)

    for account in active:
        runner = RUNNERS.get(account.source)
        if runner is None:
            now = datetime.now(timezone.utc)
            log_run(
                pipeline_name=account.pipeline_name,
                source=account.source,
                client_id=account.client_id,
                location_id=account.location_id,
                status="skip",
                started_at=now,
                finished_at=now,
            )
            print(f"[SKIP] {account.pipeline_name} - no pipeline registered for '{account.source}'")
            continue

        started_at = datetime.now(timezone.utc)
        try:
            info = runner(account, start_date=start_date, end_date=end_date)
            finished_at = datetime.now(timezone.utc)
            log_run(
                pipeline_name=account.pipeline_name,
                source=account.source,
                client_id=account.client_id,
                location_id=account.location_id,
                status="ok",
                started_at=started_at,
                finished_at=finished_at,
            )
            print(f"[OK]    {account.pipeline_name}\n{info}")
        except Exception as e:
            finished_at = datetime.now(timezone.utc)
            log_run(
                pipeline_name=account.pipeline_name,
                source=account.source,
                client_id=account.client_id,
                location_id=account.location_id,
                status="fail",
                started_at=started_at,
                finished_at=finished_at,
                error=str(e),
            )
            print(f"[FAIL] {account.pipeline_name} - {e}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("source", nargs="?", default=None)
    parser.add_argument("--start", type=date.fromisoformat, default=None, dest="start_date")
    parser.add_argument("--end", type=date.fromisoformat, default=None, dest="end_date")
    args = parser.parse_args()
    run(source=args.source, start_date=args.start_date, end_date=args.end_date)