# Automated Financial Data Ingestion Pipeline

An infrastructure-first data pipeline built on Microsoft Azure, designed to automate data extraction, manage cloud storage layers, and enforce Infrastructure-as-Code (IaC) provisioning.

## Brief

Pulls daily OHLCV data from Alpha Vantage and yfinance into an Azure Blob bronze layer. Loads parsed rows into a PostgreSQL warehouse for transformation via dbt. Trains a LightGBM model on the dbt features locally and registers it in the Azure ML model registry.
The GitHub Actions daily cron triggers have been disabled to prevent pipeline execution against offline infrastructure. The Terraform modules included in this repository can fully recreate the cloud environment on demand.

Ingestion, bronze storage, the Postgres loader, the dbt models and the LightGBM trainer are built. Serving and the dashboard are not started, and dbt and training are run by hand (no workflow yet).

## Architecture

```
Alpha Vantage / yfinance
        │
        ▼
GitHub Actions cron
        │
        ▼
Azure Blob (bronze-raw)
        │
        ▼
Azure PostgreSQL Flexible Server (bronze_raw → dbt silver, gold)
        │
        ▼
LightGBM training (local) → Azure ML model registry
```

## Stack

- **Ingestion:** Python, httpx, yfinance, Pydantic
- **Storage:** Azure Blob Storage
- **Warehouse:** Azure PostgreSQL Flexible Server
- **Infrastructure:** Terraform
- **CI/CD:** GitHub Actions
- **Secrets:** GitHub Secrets (CI), `.env` (local)
- **Transformations:** dbt
- **Modeling:** LightGBM, Azure ML SDK

## Repo layout

```
infra/                       Terraform modules
src/market_signal_pipeline/  Python source
  ingest/                    Alpha Vantage client, Yahoo Finance client, bronze writer
  load/                      blob → Postgres loader
  model/                     Walk-forward LightGBM trainer
  config.py                  pydantic-settings
scripts/                     Entrypoints
  run_ingest.py              Daily cron entrypoint
  run_backfill.py            Historical backfill entrypoint
  run_load_bronze.py         Loads bronze JSON into Postgres
  run_train.py               Trains on gold_features, registers the model in Azure ML
dbt/                         dbt project
tests/                       pytest suites
.github/workflows/           CI, daily ingest and load (schedules disabled), manual backfill
```

## Design choices

**Two ingestion sources.** Alpha Vantage handles daily incremental data on its free tier. yfinance handles historical bulk via Yahoo's unofficial endpoints

**Bronze stores raw bytes.** Source-of-truth for replay. If a transformation has a bug, rebuild silver from bronze without re-fetching.

**Best-effort per-ticker ingestion.** Independent items don't take each other down.

**Idempotent writes.** Blobs are overwritten by path and Postgres rows are upserted on (ticker, date), so every step is safe to re-run. The loader reloads all blobs in name order, so where both sources cover a date, the yfinance `historical/` blob is loaded last and wins.

**Infrastructure-as-code.** Every Azure resource declared in Terraform.

## Running locally

Requires uv, Terraform, Azure CLI, Python 3.12.

```bash
# Install dependencies
uv sync --all-extras

# Configure environment
cp .env.example .env
# Edit .env with your values

# Provision infrastructure
cd infra
terraform init
terraform apply -var="pg_allowed_ip=<your public IPv4>"
cd ..

# Run ingestion locally
uv run python scripts/run_ingest.py

# Run backfill locally
uv run python scripts/run_backfill.py

# Load bronze into Postgres (uses POSTGRES_HOST/PORT/DB/USER/PASSWORD)
uv run python scripts/run_load_bronze.py

# Build features (needs a dbt profile named market_signal_pipeline;
# the trainer reads silver_gold.gold_features)
cd dbt && uv run dbt run && cd ..

# Train and register (also needs AZURE_SUBSCRIPTION_ID, AZURE_RESOURCE_GROUP, AZURE_ML_WORKSPACE)
uv run python scripts/run_train.py
```

## Tests

```bash
uv run pytest
```

## License

MIT
