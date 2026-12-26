# Airflow dans son propre environnement ; les tâches utilisent le Python du projet.
FROM python:3.11-slim-bookworm
# Connexion lente : pip attend et réessaie au lieu d'échouer.
ENV PIP_DEFAULT_TIMEOUT=300 PIP_RETRIES=20
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements-m2.txt .
RUN --mount=type=cache,target=/root/.cache/pip pip install -r requirements-m2.txt
COPY requirements-m3.txt .
RUN --mount=type=cache,target=/root/.cache/pip pip install -r requirements-m3.txt
RUN --mount=type=cache,target=/root/.cache/pip python -m venv /opt/airflow-venv && /opt/airflow-venv/bin/pip install \
    "apache-airflow[postgres]==2.10.5" \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt
COPY . .
ENV PYTHONUNBUFFERED=1 AIRFLOW_HOME=/opt/airflow
# Ajouté à la FIN du PATH : "python" reste celui du projet.
ENV PATH="${PATH}:/opt/airflow-venv/bin"
