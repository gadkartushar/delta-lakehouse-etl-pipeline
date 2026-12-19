# Multi-Source Delta Lakehouse with Data Quality Gates

A local portfolio project demonstrating a repeatable batch pipeline with PySpark, Delta Lake, Apache Airflow, and automated quality checks. It reads NYC taxi trip Parquet, zone lookup CSV, and public TLC indicator XML, then builds Bronze, Silver, and Gold Delta tables.

> This project runs Spark locally in Docker. It is not a Databricks deployment or a managed production cluster. Use public or synthetic data only; do not add employer data or credentials.

## Architecture

```text
NYC TLC trip Parquet ─┐
Taxi zone lookup CSV ─┼─> Bronze Delta + source metadata
TLC indicator XML ───┘             │
                                    v
                       Silver clean + quarantine
                                    │
                         quality gate (15 checks)
                                    │ pass
                                    v
                         Silver Delta MERGE
                                    │
                                    v
                  Gold daily, zone, and hourly tables
```

Airflow runs the stages in order: `download → bronze → silver_clean → quality_gate → silver_merge → gold`. A failed quality gate stops downstream publishing. The DAG permits one active run at a time because the demo uses shared staging paths.

## What the pipeline demonstrates

- **Multi-format ingestion:** monthly Parquet, CSV reference data, and XML indicators.
- **Medallion layers:** raw Bronze, cleaned/quarantined Silver, and business-facing Gold aggregates.
- **Repeatable monthly loads:** Bronze replaces only the selected source month; Silver uses a deterministic hash key and Delta `MERGE`.
- **Data quality controls:** source row reconciliation, required-field checks, duplicate and rejected-row thresholds, plus distance and fare rules. Thresholds are configurable in `.env`.
- **Auditability:** source filename and ingestion timestamp are retained; rejected rows include a reason; each run writes a JSON quality report.
- **Orchestration and delivery:** Airflow task dependencies/retries, Docker, and GitHub Actions syntax/unit checks.

## Requirements

- Docker Desktop with its Linux container engine running
- Git (optional, for version control)
- About 8 GB of available memory for a monthly Spark run

The Docker image provides Python 3.11 and Java 17. No local Python or Java installation is needed for the Docker workflow.

## Run on Windows with Docker

Open PowerShell in this project folder:

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose logs airflow --tail 100
```

Open `http://localhost:8080`, sign in using the Airflow account and password shown in the container logs, enable `lakehouse_dq_pipeline`, and trigger it with:

```json
{"month":"2025-01"}
```

The DAG downloads that month’s public trip file, processes the optional zone and XML sources, runs the quality gate, and writes Gold tables only if the gate passes. Follow progress in the Airflow task log. Stop the service with:

```powershell
docker compose down
```

To preserve generated output, it stays in the project’s bind-mounted `lake/` and `reports/quality/` folders.

## Run locally without Docker

Use Python 3.11, Java 17, and a virtual environment. From PowerShell:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
$env:PYTHONPATH = "src"
python scripts/download_data.py --months 2025-01 --zones --xml
python -m lakehouse.run_pipeline --stage all --month 2025-01
```

On Windows, if the shell blocks virtual-environment activation, call `.\.venv\Scripts\python.exe` directly as above.

## Run the unit tests

The quality-rule and XML-flattening tests do not require Spark:

```powershell
python -m unittest discover -s tests -v
```

GitHub Actions runs a syntax check and the same unit suite on pushes and pull requests.

## Outputs

```text
lake/bronze/yellow_trips/                 Raw trip batches with lineage
lake/bronze/taxi_zones/                   Raw zone lookup
lake/bronze/industry_indicators/          Flattened XML records
lake/silver/yellow_trips/                 De-duplicated Delta table
lake/silver/yellow_trips_rejected/        Rejected rows and reasons
lake/gold/daily_trips/                    Daily trips and revenue
lake/gold/zone_demand/                    Pickup-zone demand and revenue
lake/gold/hourly_demand/                  Demand by weekday and hour
reports/quality/YYYY-MM.json              Gate result and measured metrics
```

Threshold defaults: at least 100,000 cleaned rows; at most 5% rejected rows; at most 1% duplicate valid rows. Override them in `.env` for a smaller test batch. The saved JSON report records the threshold and actual value for each check.

## Data sources

- NYC TLC trip records: `https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page`
- Taxi zone lookup and TLC industry indicators: public NYC Open Data endpoints configured in `scripts/download_data.py`

The public source schema and availability can change. Inspect the downloaded files and update the source mapping if the publisher changes them.

## Known scope limits

- Spark uses `local[*]`; this demonstrates Spark transformations and Delta behavior on one computer, not distributed production performance.
- The project uses open-source Delta Lake, not Databricks-managed services.
- `OPTIMIZE`/Z-ORDER is an optional optimization; the Gold table is written even if the local Delta runtime does not support it.
- Public source endpoints may change, and monthly files can be large. Start with one month.
- Record the row counts, rejection/duplicate counts, and runtime from your own successful run before adding metrics to a resume.
