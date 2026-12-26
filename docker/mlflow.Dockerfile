FROM python:3.11-slim-bookworm
# Connexion lente : pip attend et réessaie au lieu d'échouer.
ENV PIP_DEFAULT_TIMEOUT=300 PIP_RETRIES=20
RUN --mount=type=cache,target=/root/.cache/pip pip install mlflow==2.19.0 SQLAlchemy==2.0.36 psycopg2-binary==2.9.10
ENV PYTHONUNBUFFERED=1
