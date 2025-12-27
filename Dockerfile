FROM quay.io/astronomer/astro-runtime:8.8.0

RUN python -m venv /usr/local/airflow/dbt_venv \
    && /usr/local/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-bigquery==1.5.3