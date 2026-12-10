FROM python:3.12.14-slim-bookworm
RUN pip install --no-cache-dir dbt-core==1.12.8 dbt-postgres==1.11.0
# The project is mounted read-only, so build output and logs go to /tmp.
ENV HOME=/tmp \
    DBT_PROJECT_DIR=/dbt \
    DBT_PROFILES_DIR=/dbt \
    DBT_TARGET_PATH=/tmp/target \
    DBT_LOG_PATH=/tmp/logs
USER 10001
ENTRYPOINT ["dbt"]
