
FROM apache/airflow:3.3.1

ARG AIRFLOW_VERSION=3.3.1

USER airflow

RUN PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" && \
    CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" && \
    pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    pandas \
    sqlalchemy \
    pymysql \
    psycopg2-binary \
    --constraint "${CONSTRAINT_URL}"
