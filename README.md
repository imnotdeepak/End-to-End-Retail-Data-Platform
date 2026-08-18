# End-to-End Retail Data Platform

An end-to-end data engineering project that orchestrates Walmart-style retail data from Databricks ingestion through tested dbt transformations and dimensional models. Apache Airflow coordinates the pipeline, while Docker Compose provides a reproducible local orchestration environment.

## Problem statement

Retail source data arrives in a Databricks Bronze layer and must be incrementally transformed into reliable analytical datasets. The project builds technical and business Silver models, validates data quality and freshness, and publishes Gold facts and slowly changing dimensions.

## Architecture

```mermaid
flowchart TD
    A[Retail source data] --> B[Databricks Bronze]
    B -->|CDC ingestion job| C[dbt Silver technical]
    C --> D[Technical data-quality tests]
    D --> E[dbt Silver business / OBT]
    E --> F[Business data-quality tests]
    F --> G[Gold ephemeral models]
    G --> H[SCD Type 2 dimensions]
    G --> I[Fact orders]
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

The complete manual run finished successfully, with all nine task instances passing.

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

The DAG includes retry delays, task execution timeouts, a bounded Databricks polling loop, and task-level logs in the Airflow UI. Scheduling is manual by default so local setup does not launch cloud jobs unexpectedly.

## Sample dataset

The `walmart_dataset/` directory contains synthetically generated upstream retail data represented by the pipeline. These CSV files are included for reference and reproducibility; Airflow does **not** read or mount them. The active DAG triggers the configured Databricks CDC job, and dbt reads the resulting tables from the Databricks Bronze schema.

| File | Rows |
| --- | ---: |
| `customers.csv` | 2,000 |
| `employees.csv` | 250 |
| `orders.csv` | 10,000 |
| `order_items.csv` | 30,021 |
| `products.csv` | 500 |
| `stores.csv` | 25 |

The optional `walmart_dataset/load_data.py` helper loads the CSVs into an upstream PostgreSQL `raw` schema when `WALMART_DB_CONN` is configured. Install its dependency with `pip install -r walmart_dataset/requirements.txt`, then apply `walmart_dataset/ddl/walmart_schema.sql` before running the loader. It is separate from the Airflow workflow and is not required to run the DAG.

## Data model and quality

- Incremental Silver models use unique keys and `updated_timestamp` watermarks.
- dbt `source()` and `ref()` calls provide lineage and dependency resolution.
- Source freshness warns after 12 hours and errors after 24 hours.
- Schema tests cover important `not_null` and `unique` constraints.
- A custom singular test validates required OBT identifiers.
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
- Add screenshots of the Airflow graph, dbt lineage, and resulting Databricks schemas.
