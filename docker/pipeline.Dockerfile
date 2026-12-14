FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements-m2.txt .
RUN pip install --no-cache-dir -r requirements-m2.txt
COPY . .
ENV PYTHONUNBUFFERED=1
CMD ["python", "pipeline_medallion.py"]
