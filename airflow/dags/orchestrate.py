import logging
import os
import time
from datetime import timedelta

from airflow.exceptions import AirflowException
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState

LOGGER = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}


@dag(
    dag_id="orchestrate",
    schedule=os.getenv("AIRFLOW_DAG_SCHEDULE") or None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["walmart", "databricks", "dbt"],
)
def orchestrate():
    @task
    def ingest_cdc():
        host = os.getenv("DATABRICKS_HOST")
        token = os.getenv("DATABRICKS_TOKEN")
        job_id = os.getenv("DATABRICKS_JOB_ID")

        if not all((host, token, job_id)):
            raise AirflowException(
                "DATABRICKS_HOST, DATABRICKS_TOKEN, and DATABRICKS_JOB_ID must be set"
            )

        if not host.startswith(("http://", "https://")):
            host = f"https://{host}"

        ws = WorkspaceClient(
            host=host,
            token=token,
        )

        job_trigger = ws.jobs.run_now(job_id=int(job_id))
        LOGGER.info("Started Databricks CDC job run %s", job_trigger.run_id)

        poll_interval = int(os.getenv("DATABRICKS_POLL_INTERVAL_SECONDS", "15"))
        polling_timeout = int(os.getenv("DATABRICKS_POLL_TIMEOUT_SECONDS", "3600"))
        deadline = time.monotonic() + polling_timeout

        while time.monotonic() < deadline:
            job_run = ws.jobs.get_run(job_trigger.run_id)

            if job_run.state.life_cycle_state in {
                RunLifeCycleState.TERMINATED,
                RunLifeCycleState.SKIPPED,
                RunLifeCycleState.INTERNAL_ERROR,
            }:
                if job_run.state.result_state == RunResultState.SUCCESS:
                    LOGGER.info("Databricks CDC job completed successfully")
                    return

                raise AirflowException(
                    f"Databricks CDC job failed with state: {job_run.state.result_state}"
                )

            time.sleep(poll_interval)

        raise AirflowException(
            f"Databricks CDC job exceeded the {polling_timeout}-second polling timeout"
        )

    @task.bash
    def source_freshness():
        return "cd /opt/airflow/walmart_project && dbt source freshness --profiles-dir ."

    silver_technical = BashOperator(
        task_id="silver_technical",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt run --select path:models/silver_t --profiles-dir .",
    )

    silver_technical_tests = BashOperator(
        task_id="silver_technical_tests",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt test --select path:models/silver_t --profiles-dir .",
    )

    silver_business = BashOperator(
        task_id="silver_business",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt run --select path:models/silver_b --profiles-dir .",
    )

    silver_business_tests = BashOperator(
        task_id="silver_business_tests",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt test --select path:models/silver_b --profiles-dir .",
    )

    gold_ephemeral = BashOperator(
        task_id="gold_ephemeral",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt run --select path:models/gold/ephemeral --profiles-dir .",
    )

    gold_dimensions = BashOperator(
        task_id="gold_dimensions",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt snapshot --profiles-dir .",
    )

    gold_facts = BashOperator(
        task_id="gold_facts",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt run --select path:models/gold/fact --profiles-dir .",
    )

    gold_tests = BashOperator(
        task_id="gold_tests",
        cwd="/opt/airflow/walmart_project",
        bash_command="dbt test --select path:models/gold path:snapshots --profiles-dir .",
    )

    (
        ingest_cdc()
        >> source_freshness()
        >> silver_technical
        >> silver_technical_tests
        >> silver_business
        >> silver_business_tests
        >> gold_ephemeral
        >> gold_dimensions
        >> gold_facts
        >> gold_tests
    )


orchestrate_dag = orchestrate()
