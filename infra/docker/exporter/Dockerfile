# Pipeline exporter (Task 28): one stdlib HTTP server plus psycopg, no other dependencies.
FROM python:3.12.14-slim-bookworm

RUN pip install --no-cache-dir psycopg[binary]==3.3.9 \
    && useradd --uid 1000 --no-create-home exporter
USER 1000
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "banking_cdc.monitoring.exporter"]
