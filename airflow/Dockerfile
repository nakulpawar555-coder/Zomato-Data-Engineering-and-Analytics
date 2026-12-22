FROM apache/airflow:3.0.3-python3.11
USER airflow
RUN pip install --no-cache-dir "apache-airflow==3.0.3" apache-airflow-providers-fab apache-airflow-providers-snowflake \
    --constraint "${HOME}/constraints.txt" && pip check
RUN python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-core==1.12.8" "dbt-snowflake==1.12.6" && \
    /opt/airflow/dbt_venv/bin/pip check && /opt/airflow/dbt_venv/bin/dbt --version
