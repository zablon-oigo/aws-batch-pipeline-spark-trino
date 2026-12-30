FROM apache/airflow:3.4.0

ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.12

RUN pip install --no-cache-dir \
    apache-airflow-providers-cncf-kubernetes \
    apache-airflow-providers-amazon \
    pandas \
    requests \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

COPY airflow/dags/ ${AIRFLOW_HOME}/dags/

COPY spark/ ${AIRFLOW_HOME}/spark/