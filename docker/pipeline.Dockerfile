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
COPY . .
ENV PYTHONUNBUFFERED=1
CMD ["python", "pipeline_medallion.py"]
