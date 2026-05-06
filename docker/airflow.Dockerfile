# Airflow image with hn_lake installed as a Python package.
# Builds on the official slim Airflow image.
FROM apache/airflow:2.10.3-python3.11

USER root
WORKDIR /opt/airflow

COPY pyproject.toml README.md /tmp/pkg/
COPY src /tmp/pkg/src

USER airflow
RUN pip install --no-cache-dir /tmp/pkg

USER root
RUN rm -rf /tmp/pkg

USER airflow
