# Olist Lakehouse

A local batch pipeline for Brazilian e-commerce data. Airflow coordinates PySpark jobs that turn four Olist CSV files into Delta tables, sales reports and delivery risk estimates. PostgreSQL and CSV expose the same four outputs.

![Olist batch architecture](docs/architecture-diagram.png)

## Run a sample

Use Docker Desktop with Linux containers and Compose v2, Python 3.10+ and roughly 8 GB available to Docker. Run these commands from the repository root in PowerShell.

```powershell
Copy-Item .env.example .env
python -c "import secrets; print(secrets.token_hex(32))"
notepad .env
```

Generate a different value for each empty variable in `.env` with the Python command above. Use hexadecimal characters so the PostgreSQL connection URL stays valid. Keep the file private. Existing installations should keep their original database credentials.

```powershell
python scripts/setup_sample_data.py
docker compose up -d --build
python scripts/simulate_stream.py
```

Open [Airflow](http://localhost:8088) as `admin` with your configured password. Follow `olist_lakehouse` in Grid. When the batch appears in `data/archive/`, run `python scripts/check_results.py`. A new sensor waiting for the next batch is expected. The first image build downloads Java, Spark and Airflow.

Run the simulator again to publish the next purchase month. Use `--interval 15` for all remaining months. Stop services with `docker compose down`. Keep the database volumes for subsequent runs.

## Run the original dataset

Start with a fresh data directory and Compose project. For a separate installation, stop the sample stack and set `OLIST_DATA_DIR=./data-kaggle` and `COMPOSE_PROJECT_NAME=olist-kaggle` in your private configuration. Place the [four Kaggle files](docs/data_sources.md) in `data-kaggle/source/` instead of running the generator.

```powershell
docker compose up -d --build
python scripts/simulate_stream.py --backfill-through 2018-09
python scripts/simulate_stream.py
```

Once both batches have been archived, run `python scripts/check_full_source.py`. This checks the full archive against the original inputs, recreates sales by state and category, verifies labels and model metrics, and compares every CSV to PostgreSQL.

## Results from 99,441 orders

| Table in PostgreSQL schema `gold` | Grain | Reference result |
| --- | --- | --- |
| revenue_by_state_category | State and product category | BRL 13,221,498.11 delivered merchandise, excluding freight |
| monthly_lateness | Purchase month | 6,534 late deliveries out of 96,470 eligible orders (6.77%) |
| ml_late_predictions | Eligible order | 98,207 scores, including 1,737 orders without labels |
| ml_metrics | Latest run | ROC AUC 0.596 on 19,294 chronologically held-out orders |

The backfill took 101 seconds and the October batch took 93 seconds on the test machine, excluding startup. October contained four canceled orders and no items. Sales and delivery counts stayed unchanged.

The random forest scored worse on Brier loss (0.04323) than predicting the training late rate for everyone (0.03539). Treat these estimates as an experiment. The data already includes historical outcomes. A live evaluation would also need to account for when each label became available.

## Development and reporting

```powershell
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

Tests use temporary data and run without Docker. For Power BI, import the CSV files under `<OLIST_DATA_DIR>/gold_exports/` or connect to PostgreSQL at `127.0.0.1:5433`, database and user `olist`. Refresh after archival. Each table is replaced independently.

See the [architecture and operations guide in French](docs/architecture.md) for the data model, replay semantics, Power BI setup and verification notes. The current implementation runs locally. AWS, Databricks and a Power BI report are outside this release.
