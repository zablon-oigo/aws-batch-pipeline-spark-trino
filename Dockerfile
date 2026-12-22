FROM apache/airflow:3.4.0

RUN pip install --no-cache-dir \
    "apache-airflow-providers-cncf-kubernetes==12.0.0"
