FROM apache/airflow:3.3.1

USER root

RUN apt-get update && apt-get install -y gcc && apt-get clean

USER airflow

COPY --chown=airflow:root requirements-airflow.txt /opt/airflow/requirements-airflow.txt

RUN pip install --no-cache-dir -r /opt/airflow/requirements-airflow.txt
