FROM python:3.12-slim-bookworm AS base
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless ca-certificates procps \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -m -u 10001 -U taxi \
    && install -d -o taxi -g taxi /app /app/data /app/data/bronze /app/data/silver /opt/airflow

# Instale o Airflow antes de copiar o código para reaproveitar o cache da imagem.
FROM base AS airflow-deps
RUN python -m venv /opt/af \
    && /opt/af/bin/pip install apache-airflow==3.1.8 \
       -c https://raw.githubusercontent.com/apache/airflow/constraints-3.1.8/constraints-3.12.txt

FROM base AS pipeline
WORKDIR /app
COPY requirements.txt ./
RUN python -m venv /opt/app && /opt/app/bin/pip install -r requirements.txt
COPY requirements-dbt.txt ./
RUN python -m venv /opt/dbt && /opt/dbt/bin/pip install -r requirements-dbt.txt
ENV PATH="/opt/app/bin:/opt/dbt/bin:${PATH}" \
    PYSPARK_PYTHON=/opt/app/bin/python SPARK_LOCAL_IP=127.0.0.1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false

COPY src src
COPY sql sql
COPY tests tests
COPY --chown=taxi:taxi dbt dbt
USER taxi
CMD ["python", "-m", "src.pipeline"]

FROM pipeline AS orchestration
COPY --from=airflow-deps /opt/af /opt/af
COPY dags /app/dags
ENV AIRFLOW_HOME=/opt/airflow AIRFLOW__CORE__DAGS_FOLDER=/app/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=false
# Use o executável do ambiente do Airflow. O PATH mantém o Python do pipeline.
CMD ["/bin/sh", "-ec", "/opt/af/bin/airflow db migrate && exec /opt/af/bin/airflow dags test urban_mobility"]
