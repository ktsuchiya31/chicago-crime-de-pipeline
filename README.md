# Chicago Crime Data Pipeline

An end-to-end batch data engineering project: Chicago crime records are pulled from the city's open data API, landed in S3, orchestrated with Airflow, loaded into Redshift Serverless through a validation gate, modeled with dbt, tested and deployed by GitHub Actions CI/CD, and served to a Power BI dashboard.

## Architecture

```mermaid
flowchart LR
    API["Chicago Data Portal API"] --> ING["Python ingestion<br/>pandas + boto3"]
    subgraph AF["Airflow DAG: ingest_crimes (Astro CLI + Docker)"]
        ING --> QC["Row count, required column<br/>and null rate checks"]
    end
    ING --> S3[("AWS S3<br/>raw/crimes_YYYY.csv")]
    S3 -->|"COPY (deploy job)"| INC[("chicago_raw.crimes_incoming")]
    INC --> GATE{"Validation gate"}
    GATE -->|pass| RAW[("chicago_raw.crimes")]
    GATE -->|fail| STOP["Deploy fails,<br/>production untouched"]
    RAW -->|"dbt build"| STG["chicago_staging<br/>stg_crime_reports"]
    STG --> MART["chicago_marts<br/>2 aggregate tables"]
    MART --> PBI["Power BI dashboard"]
    CI["GitHub Actions CI"] -.->|"dbt build + test<br/>in ci_ schemas"| STG
```

Ingestion and its data quality checks are orchestrated by Airflow. Loading into Redshift and publishing the dbt models is done by the GitHub Actions deploy job, which only promotes new data to production if it passes a validation gate (see [CI/CD](#cicd)).

## Dashboard

![Power BI Dashboard](docs/images/Chicago-Crime-Dashboard.png)

*Each year is capped at 100K rows by the API pull, so year-over-year trends reflect this sample, not actual Chicago crime levels.*

## dbt lineage and docs

![dbt Lineage Graph](docs/images/Chicago-crime-Lineage-Graph.png)

![dbt Catalog](docs/images/Chicago-Crime-Column.png)

## Stack

| Layer | Tool |
|-------|------|
| Ingestion | Python (pandas, requests, boto3) |
| Orchestration | Apache Airflow via Astro CLI + Docker |
| Storage | AWS S3 |
| Warehouse | AWS Redshift Serverless |
| Transformation and testing | dbt Core (dbt-redshift) |
| CI/CD | GitHub Actions |
| Visualization | Power BI (ODBC connection to Redshift) |

## How it works

1. **Ingest** (`scripts/ingest_crimes.py`): for each year 2001-2026 it queries the [Chicago crimes dataset](https://data.cityofchicago.org/resource/ijzp-q8t2.json) (Socrata API), drops the nested `location` column, fixes the column order, de-duplicates on `id`, and writes `raw/crimes_<year>.csv` to S3.
2. **Orchestrate** (`dags/ingest_crimes_dag.py`): the `ingest_crimes` DAG (`@daily`, `catchup=False`) runs the ingestion, then three parallel checks: row count is at least 1,000, the required columns (`id`, `date`, `primary_type`, `district`, `latitude`, `longitude`) are present, and null rates stay under their limits (0.1% for `id`, `date` and `primary_type`; 1% for `district`). A failed check fails the run.
3. **Load through a gate** (`scripts/load_to_redshift.py`): a Redshift `COPY` loads every file under `raw/` into `chicago_raw.crimes_incoming`. The script then checks that there are at least 1,000 rows, no duplicate ids, null rates under their limits, and no more than 10% fewer rows than production. Only if every check passes is `chicago_raw.crimes` replaced with the incoming rows, in a single transaction. If a check fails the script exits with an error and production is left untouched. The raw tables are all `VARCHAR` on purpose: older years contain values like `-` in numeric fields that make typed `COPY` fail, so casting is done in dbt.
4. **Transform** (`dbt/chicago_crime`): `stg_crime_reports` casts types, renames `date` to `crime_date`, and de-duplicates on `id`. Two marts, materialized as tables, aggregate crime count, arrests and arrest rate by district and year and by crime type and year.
5. **Test and deploy**: GitHub Actions runs CI on every push and pull request, and deploys on every push to `main` (see [CI/CD](#cicd)).
6. **Serve**: Power BI reads the `chicago_marts` tables over ODBC.

## Dataset

- Source: City of Chicago, Crimes - 2001 to Present
- 21 columns loaded (the API returns 22; the nested `location` column is dropped)
- Years 2001-2026, 26 files of 100,000 rows each, about 2.6 million rows loaded
- **This is a sample, not the full history.** Each year is capped at 100,000 rows by the API `$limit` in the ingestion script, and the busiest years have more records than that.

## Warehouse layout

| Schema | Contents |
|--------|----------|
| `chicago_raw` | `crimes`: untyped raw table read by dbt; `crimes_incoming`: where each load lands before it passes the gate |
| `chicago_staging` | `stg_crime_reports`: typed, de-duplicated view |
| `chicago_marts` | `mart_crimes_by_district`, `mart_crimes_by_type_year`: aggregated tables for BI |

A custom `generate_schema_name` macro makes dbt use the configured schema name as-is instead of prefixing it with the target schema. For the `ci` target it prefixes every schema with `ci_`, so CI builds never touch production.

## Data quality

| Where | Check |
|-------|-------|
| Airflow | Row count >= 1,000 |
| Airflow | Required columns present |
| Airflow | Null rate <= 0.1% for `id`, `date`, `primary_type`; <= 1% for `district` |
| Load gate | Row count >= 1,000, no duplicate ids, same null limits, row count not more than 10% below production; production is only replaced if all pass |
| dbt | `id`: `not_null`, `unique` |
| dbt | `primary_type`: `not_null`, `accepted_values` (34 values, including legacy `CRIM SEXUAL ASSAULT` and `RITUALISM` found in older years) |
| dbt | `crime_date`: `not_null` |
| dbt | `district`: `not_null` at `warn` severity (32 known null rows in the older data) |

## CI/CD

`.github/workflows/dbt_ci.yml` has two jobs. Runs are serialized with a concurrency group so two never touch the warehouse at once.

**CI** runs on every push and pull request to `main`:
1. Unit tests for the load gate (`tests/test_load_gate.py`).
2. `dbt build --target ci`: builds every model into throwaway `ci_chicago_*` schemas (never production) and runs all dbt tests.
3. Drops the throwaway schemas, even if the build failed.

**CD** runs on a push to `main` (or a manual run), only after CI passes:
1. `scripts/load_to_redshift.py` loads S3 into `chicago_raw.crimes_incoming`, validates it, and promotes it to `chicago_raw.crimes` only if the gate passes. A failure stops the deploy with production untouched.
2. `dbt build --target dev` rebuilds and tests the production models in dependency order. If a staging test fails, the marts are skipped and keep their last good data.

Required repository secrets: `REDSHIFT_HOST`, `REDSHIFT_USER`, `REDSHIFT_PASSWORD`, `REDSHIFT_IAM_ROLE_ARN` (the role attached to the Redshift namespace, with S3 read access) and `S3_BUCKET`.

## Running it yourself

Prerequisites: Docker Desktop, Astro CLI, Python 3.11+, dbt-redshift, an AWS account, Power BI Desktop (optional).

1. Clone and configure
   ```bash
   git clone https://github.com/ktsuchiya31/chicago-crime-de-pipeline.git
   cd chicago-crime-de-pipeline
   cp .env.example .env   # then fill in your values
   ```
2. In AWS, create an S3 bucket and a Redshift Serverless workgroup in the same region, plus an IAM role with S3 read access associated with the Redshift namespace.
3. In the Redshift query editor, run `sql/01_create_schemas_and_raw_table.sql`.
4. Ingest: start Airflow with `astro dev start`, open the Airflow UI and trigger `ingest_crimes` (it makes 26 sequential API calls and takes a while), or run `python scripts/ingest_crimes.py`.
5. Load: `pip install redshift-connector`, put `REDSHIFT_*`, `REDSHIFT_IAM_ROLE_ARN` and `S3_BUCKET` in `.env` (or your environment), then run `python scripts/load_to_redshift.py`. In practice the GitHub Actions deploy job does this for you on every push to `main`.
6. Transform and test:
   ```bash
   cp dbt/chicago_crime/profiles.yml.example ~/.dbt/profiles.yml   # reads credentials from env vars
   cd dbt/chicago_crime
   dbt build
   ```
7. Dashboard: create an ODBC DSN for Redshift and load the `chicago_marts` tables in Power BI (`powerbi/Chicago-Crime-Dashboard.pbix`).

## Project structure

```
.
├── dags/
│   ├── ingest_crimes_dag.py        # ingestion + data quality checks
│   └── hello_chicago.py            # smoke-test DAG
├── scripts/
│   ├── ingest_crimes.py            # API -> S3
│   ├── load_to_redshift.py         # S3 -> Redshift through the validation gate
│   ├── download_data.py            # one-off sample download for exploration
│   └── test_s3.py                  # S3 connectivity check
├── sql/
│   └── 01_create_schemas_and_raw_table.sql
├── dbt/chicago_crime/
│   ├── models/staging/             # sources.yml, schema.yml (tests), stg_crime_reports.sql
│   ├── models/marts/               # mart_crimes_by_district, mart_crimes_by_type_year
│   ├── macros/                     # generate_schema_name.sql, drop_ci_schemas.sql
│   └── profiles.yml.example
├── docs/images/                    # dashboard, lineage graph, dbt catalog
├── powerbi/Chicago-Crime-Dashboard.pbix
├── .github/workflows/dbt_ci.yml
├── .env.example
├── Dockerfile / requirements.txt   # Astro runtime image and Python dependencies
└── tests/                          # load gate unit tests, Astro example DAG tests
```

## Limitations and next steps

- **Ingestion and deploy are separate.** Airflow (running locally) lands data in S3, and the GitHub Actions deploy job loads it, so a new load happens when someone pushes to `main` or runs the workflow by hand. A next step is triggering the deploy from the DAG or on a schedule.
- **The gate checks the data's shape, not its truth.** It catches duplicates, missing values and unexpected shrinkage, but it can't tell whether the source API itself returned wrong values.
- **Full reload every run.** The DAG re-pulls all 26 years each time and the year range (`range(2001, 2027)`) is hardcoded. An incremental load keyed on `updated_on` would fit better with a daily schedule.
- **Sampled data.** 100,000 rows per year is a cap, not the complete dataset.
- **Network shortcut.** Redshift is publicly reachable so GitHub-hosted runners can connect. A production setup would use private networking with a self-hosted runner or VPN.
- **No failure alerting.** Failed runs show up in the Airflow UI only; email or Slack callbacks are not configured.
- **Power BI is desktop-only.** The dashboard needs a local ODBC connection, so a hosted dashboard (for example Streamlit) would be easier for others to view.
