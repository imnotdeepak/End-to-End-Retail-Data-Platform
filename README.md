# End-to-End Retail Data Platform

An end-to-end data engineering project that orchestrates Walmart-style retail data from Databricks ingestion through tested dbt transformations and dimensional models. Apache Airflow coordinates the pipeline, while Docker Compose provides a reproducible local orchestration environment.

## Problem statement

Retail source data in PostgreSQL is ingested into a Databricks Bronze layer and must be incrementally transformed into reliable analytical datasets. The project builds technical and business Silver models, validates data quality and freshness, and publishes Gold facts and slowly changing dimensions.

## Architecture

```mermaid
flowchart TD
    A[PostgreSQL source on Neon] -->|Databricks ingestion job| B[Databricks Bronze]
    B --> C[dbt Silver technical]
    C --> D[Technical data-quality tests]
    D --> E[dbt Silver business / OBT]
    E --> F[Business data-quality tests]
    F --> G[Gold ephemeral models]
    G --> H[SCD Type 2 dimensions]
    G --> I[Fact orders]
    H --> L[Gold data-quality tests]
    I --> L
    J[Apache Airflow] -. orchestrates .-> B
    J -. orchestrates .-> C
    J -. orchestrates .-> H
    J -. orchestrates .-> I
    K[Docker Compose] -. runs .-> J
```

## Project screenshots

### Airflow orchestration

The Airflow DAG coordinates ingestion, freshness validation, layered dbt transformations, tests, snapshots, and fact generation.

![Airflow DAG dependency graph](screenshots/airflow-dag-graph.png)

A complete manual run finished successfully. This screenshot predates the `gold_tests` task, so it shows nine task instances; the current DAG has ten.

![Successful Airflow task instances](screenshots/airflow-tasks-run.png)

### dbt execution and lineage

Airflow captures dbt output in task logs, including incremental model results and the final execution summary.

![Successful dbt execution log in Airflow](screenshots/airflow-dbt-test-log.png)

The dbt lineage graph traces six Bronze sources through Silver technical models and the business OBT into Gold facts, dimensions, and data-quality tests.

![dbt model lineage graph](screenshots/dbt-lineage.png)

### Databricks ingestion and Gold outputs

The Databricks ingestion job processes the six retail entities into Bronze streaming tables before dbt transformations begin.

![Successful Databricks CDC ingestion job](screenshots/databricks-cdc-job.png)

The final Gold schema contains five snapshot-backed dimensions and the `fact_orders` fact table.

![Databricks Gold tables](screenshots/databricks-tables.png)

## Technology stack

- Apache Airflow 3 with CeleryExecutor
- dbt Core and dbt-databricks
- Databricks SQL Warehouse and Jobs API
- PostgreSQL and Redis
- Docker Compose
- Python, SQL, and YAML

## Pipeline flow

The `orchestrate` DAG runs these quality-gated stages:

1. Trigger and monitor the Databricks CDC ingestion job.
2. Validate Bronze source freshness.
3. Build and test incremental Silver technical models.
4. Build and test the Silver business one-big-table model.
5. Compile Gold ephemeral transformations.
6. Build snapshot-backed dimensions with historical tracking.
7. Build the Gold fact table.
8. Test the Gold fact table and dimensions.

The DAG includes retry delays, task execution timeouts, a bounded Databricks polling loop, and task-level logs in the Airflow UI. Scheduling is manual by default so local setup does not launch cloud jobs unexpectedly.

## Sample dataset

The `walmart_dataset/` directory contains synthetically generated upstream retail data. Airflow does **not** read or mount these CSV files. They are loaded into the PostgreSQL source database, which the Databricks ingestion job reads into the Bronze schema; dbt then reads from Bronze.

| File | Rows |
| --- | ---: |
| `customers.csv` | 2,000 |
| `employees.csv` | 250 |
| `orders.csv` | 10,000 |
| `order_items.csv` | 30,021 |
| `products.csv` | 500 |
| `stores.csv` | 25 |

### Source database

The source is a PostgreSQL database hosted on [Neon](https://neon.tech). The ingestion pipeline reads `tsdb.raw.<table>`, so the database must be named `tsdb` and the tables must live in the `raw` schema. It uses Databricks' query-based PostgreSQL connector, which picks up new and changed rows by `updated_timestamp`; logical replication is not required.

To build or rebuild the source:

1. Create a PostgreSQL database named `tsdb` that Databricks can reach over SSL.
2. Apply `walmart_dataset/ddl/walmart_schema.sql`.
3. Load the CSVs:

   ```powershell
   pip install -r walmart_dataset/requirements.txt
   $env:WALMART_DB_CONN = "postgresql://USER:PASSWORD@HOST:5432/tsdb?sslmode=require"
   python walmart_dataset/load_data.py
   ```

4. Point the Databricks Unity Catalog connection `walmart_db` at the database's host, port, user, and password. The connection holds these credentials; they are not stored in this repository.

## Data model and quality

- Incremental Silver models use unique keys and `updated_timestamp` watermarks.
- dbt `source()` and `ref()` calls provide lineage and dependency resolution.
- Source freshness warns after 12 hours. It is warn-only because the sample dataset is static.
- The business OBT and `fact_orders` have one row per order line (`order_item_id`). `total_amount` is the order-level total repeated on each line, so sum `line_amount` for revenue.
- Orders do not record an employee, so the employee dimension is built directly from the employee model rather than joined onto order lines.
- Uniqueness tests on `obt_b`, `fact_orders`, and the current rows of `dim_orders` fail the pipeline if order lines or orders are duplicated.
- Schema tests cover important `not_null` and `unique` constraints in the Silver layer.
- A warn-only singular test flags missing OBT identifiers.
- Gold snapshots retain timestamp-based dimension history.

## Repository layout

```text
airflow/
  dags/orchestrate.py       Airflow pipeline definition
  docker-compose.yaml       Local Airflow infrastructure
  Dockerfile                Custom Airflow image with dbt
  walmart_project/
    models/                 Silver and Gold dbt models
    snapshots/              Historical dimensions
    tests/                  Custom data-quality tests
    profiles.yml            Environment-driven Databricks profile
walmart_dataset/
  data/                     Sample upstream CSV files
  ddl/                      Optional PostgreSQL source schema
  load_data.py              Optional standalone source-data loader
  requirements.txt          Optional loader dependency
```

## Local setup

Prerequisites:

- Docker Desktop with Docker Compose
- A Databricks workspace, SQL warehouse, and ingestion job
- A PostgreSQL source database loaded as described in [Source database](#source-database)

Create the local environment file:

```powershell
Copy-Item airflow\.env.example airflow\.env
```

Generate a Fernet key and place it in `airflow/.env`:

```powershell
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Set the Databricks host, HTTP path, token, and job ID in `airflow/.env`. Never commit this file. Then start the stack:

```powershell
cd airflow
docker compose up -d --build
```

Open Airflow at [http://localhost:8081](http://localhost:8081), enable the `orchestrate` DAG, and trigger a manual run. Task stdout and dbt output are available from each task's **Logs** tab.

To enable automatic runs, set `AIRFLOW_DAG_SCHEDULE` in `airflow/.env` to a cron expression such as `0 6 * * *`, then recreate the Airflow services.

## Engineering decisions

- The dbt project lives at `airflow/walmart_project/` and is mounted into every Airflow component at `/opt/airflow/walmart_project`.
- Credentials are injected at runtime rather than stored in Python or YAML.
- Explicit path selectors make each Airflow stage correspond to a dbt model layer.
- Manual scheduling is the safe local default because the ingestion stage starts a cloud job.

## Future improvements

- Replace polling with the Databricks Airflow provider's deferrable operator or sensor.
- Store Airflow logs remotely for multi-host deployments.
- Add alerting for failed runs and freshness SLA violations.
- Add CI checks for DAG imports, `dbt parse`, and SQL quality.
