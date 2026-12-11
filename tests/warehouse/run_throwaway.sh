#!/usr/bin/env bash
# Builds every dbt model and test against a throwaway PostgreSQL holding synthetic rows, then
# checks the PII grants. Needs Docker and nothing from .env. Run by `make test-warehouse`.
set -euo pipefail
export MSYS_NO_PATHCONV=1
root="$(cd "$(dirname "$0")/../.." && pwd)"
if command -v cygpath >/dev/null; then root="$(cygpath -w "$root")"; fi
name="warehouse-test-$$"
env_args=(-e POSTGRES_USER=u -e POSTGRES_PASSWORD=throwaway -e POSTGRES_DB=d
    -e RECON_WRITER_PASSWORD=throwaway -e DW_LOADER_PASSWORD=throwaway
    -e DW_TRANSFORMER_PASSWORD=throwaway -e AIRFLOW_DB_PASSWORD=throwaway
    -e GRAFANA_DB_PASSWORD=throwaway)

cleanup() {
    docker rm -f "$name" >/dev/null 2>&1 || true
    docker network rm "$name" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker build -q -t banking-cdc/dbt:1.12.8 "$root/infra/docker/dbt" >/dev/null
docker network create "$name" >/dev/null
docker run -d --name "$name" --network "$name" "${env_args[@]}" \
    -v "$root/sql/warehouse:/docker-entrypoint-initdb.d:ro" postgres:17.12 >/dev/null
# TCP is only opened once the init scripts have finished.
for _ in $(seq 60); do
    docker exec "$name" pg_isready -h 127.0.0.1 >/dev/null 2>&1 && break
    sleep 2
done

sql() { docker exec -i "$name" psql -q -U u -d d <"$1"; }
dbt() {
    docker run --rm --network "$name" "${env_args[@]}" -e POSTGRES_HOST="$name" \
        -v "$root/dbt_project:/dbt:ro" banking-cdc/dbt:1.12.8 "$@"
}

sql "$(dirname "$0")/sample_data.sql"
dbt build
dbt build # a second run exercises the incremental path
sql "$(dirname "$0")/pii_access.sql"
# A tampered balance must be caught (R-12.3).
docker exec "$name" psql -q -U u -d d -c \
    "UPDATE gold.fct_daily_balances SET closing_balance = closing_balance + 1 WHERE balance_date = '2026-01-03'"
# Only the proof's own failure counts; a broken connection or compile error must not.
output="$(dbt test --select rec_balance_proof_test || true)"
if ! grep -Eq 'FAIL [0-9]+ rec_balance_proof_test' <<<"$output"; then
    echo "$output"
    echo "a tampered balance was not detected" >&2
    exit 1
fi
echo "tampered balance detected"
# A missing balance must be caught too.
docker exec "$name" psql -q -U u -d d -c \
    "UPDATE gold.fct_daily_balances SET closing_balance = NULL WHERE balance_date = '2026-01-03'"
output="$(dbt test --select rec_balance_proof_test || true)"
if ! grep -Eq 'FAIL [0-9]+ rec_balance_proof_test' <<<"$output"; then
    echo "$output"
    echo "a missing balance was not detected" >&2
    exit 1
fi
echo "missing balance detected"
