FROM python:3.11-slim-bookworm
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer_transactions.py .
COPY ingestion ./ingestion
ENV PYTHONUNBUFFERED=1
