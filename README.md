# Conduit

A multi-tenant marketing data pipeline for a digital agency managing 600+ clients. Conduit ingests data from marketing platforms into a shared BigQuery data warehouse using [dlt](https://dlthub.com/), with [dbt](https://www.getdbt.com/) handling downstream transformation.

This repo is the ingestion layer — POC phase with one live client, DuckDB for local development.

---

## The problem

Most agency data pipelines are built per-client: separate tables, separate pipelines, separate everything. That works at 10 clients. It breaks at 600. Conduit treats the warehouse as a shared resource from day one, with every design decision made at the scale of the full client roster.

---

## Architecture

```
source_accounts.yaml          # one row per platform account to sync
        │
        ▼
  orchestrator.py             # loads active accounts, dispatches to runners
        │
  ┌─────┴──────────────────────────────────────┐
  │  pipelines/                                 │
  │  ├── google_analytics.py                    │
  │  ├── google_business.py      ──► dlt ──► DuckDB  (local dev)
  │  ├── search_console.py                      │         or
  │  ├── meta_ads.py                            │     BigQuery  (prod)
  │  ├── go_high_level.py                       │
  │  ├── google_auth.py                         │
  │  ├── ghl_auth.py                            │
  │  └── meta_auth.py                           │
  └─────────────────────────────────────────────┘
        │
  run_logger.py               # appends a status row per pipeline run
```

**Local dev:** DuckDB. No cloud credentials needed, schema is inspected locally.  
**Production:** BigQuery, toggled via `DESTINATION=bigquery` env var.

---

## Data sources

| Source | Data | API |
|---|---|---|
| `google_analytics` | GA4 sessions by source/medium, device, landing page | Analytics Data API v1beta |
| `search_console` | Queries, clicks, impressions, position by page | Search Console API v3 |
| `google_business` | GBP impressions, calls, direction requests, reviews | Business Profile Performance API + My Business API v4 |
| `meta_ads` | Ad-level daily spend, impressions, clicks, actions | Meta Marketing API (Graph API) |
| `go_high_level` | CRM contacts + form submissions | GoHighLevel API v2 |
| `google_ads` | Paid search/display performance | Google Ads API *(planned)* |
| `meta_organic` | Facebook/Instagram organic metrics | Meta Graph API *(planned)* |
| `youtube` | Channel and video performance | YouTube Data + Analytics APIs *(planned)* |

---

## Key design decisions

**Shared tables, not one-table-per-client.**  
All clients land in the same BigQuery tables, partitioned by date and clustered by `client_id`. This keeps query costs predictable, makes cross-client analysis trivial, and avoids a schema management nightmare at 600+ clients.

**Source accounts as config, not code.**  
`source_accounts.yaml` is the single source of truth for what to sync and for whom. Each row maps to one platform API account. In production this moves to Postgres. Adding a new client means adding rows — no new code, no new tables.

**`coverage` field handles multi-location clients.**  
Some clients run one ad account across all their locations (`shared`); others have per-location accounts (`single`). The coverage field encodes this in the config so pipelines don't need to know.

**`pipeline_name` is globally unique per account.**  
dlt uses `pipeline_name` to store incremental state. Constructing it as `{source}_{client_id}_{location_id}_{id}` ensures no two accounts ever share state, even across sources.

**Credentials resolved from env var prefixes.**  
`credentials_ref: "secrets/google/gbp_oauth_token"` resolves to all env vars prefixed with `GOOGLE_GBP_OAUTH_TOKEN_`. Adding a new credential is just adding env vars — no credential store to configure.

**Raw data lands faithfully.**  
No unit conversions (e.g. cost_micros → dollars), no reshaping during ingestion. dlt infers and evolves schemas automatically. Transformation is dbt's job.

**BigQuery partitioning and clustering are set at ingestion time.**  
`bigquery_adapter()` annotates each resource with partition column and cluster keys before the pipeline runs. The warehouse is query-optimized from the first row.

---

## Project structure

```
conduit/
├── orchestrator.py          # entry point — run all or one source
├── config.py                # SourceAccount dataclass, YAML loader, destination config
├── credentials.py           # env var → credentials dict resolver
├── run_logger.py            # per-run status log (DuckDB)
├── source_accounts.yaml     # client/account configuration
├── sources.md               # API reference for all sources
├── pipelines/
│   ├── date_utils.py        # parse Google date formats, ISO timestamps
│   ├── google_auth.py       # OAuth2 refresh token exchange
│   ├── ghl_auth.py          # GHL company + location token exchange
│   ├── meta_auth.py         # Meta access token passthrough
│   ├── google_analytics.py
│   ├── google_business.py
│   ├── search_console.py
│   ├── meta_ads.py
│   └── go_high_level.py
└── scripts/
    └── get_ghl_secret.py    # one-time GHL authorization code → refresh token
```

---

## Setup

**Requirements:** Python 3.12+

```bash
pip install -r requirements.txt
cp .env.example .env
# fill in credentials in .env
```

See [.env.example](.env.example) for all required environment variables and how to obtain them.

---

## Running

```bash
# run all active sources
python orchestrator.py

# run one source
python orchestrator.py google_analytics

# run with a specific date range
python orchestrator.py meta_ads --start 2025-01-01 --end 2025-01-31
```

Pipeline run status is logged to `run_log.duckdb`:

```sql
SELECT * FROM pipeline_runs ORDER BY started_at DESC;
```

---

## Roadmap

- [ ] Google Ads pipeline
- [ ] Meta Organic pipeline  
- [ ] BigQuery production deployment
- [ ] dbt transformation layer (sessions → conversions → ROAS)
- [ ] Scheduling (Airflow or Cloud Scheduler)
- [ ] Backfill support per account
