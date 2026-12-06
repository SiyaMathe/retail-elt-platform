# Airflow 3 image with the retail-elt loader and dbt-duckdb installed.
FROM apache/airflow:3.3.2-python3.12

USER airflow
COPY --chown=airflow:root pyproject.toml README.md /opt/retail-elt/
COPY --chown=airflow:root src /opt/retail-elt/src

# Pin apache-airflow to the image's own version so installing our package never upgrades it.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "/opt/retail-elt[dbt]"
