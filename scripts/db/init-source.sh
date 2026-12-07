#!/usr/bin/env bash
# Apply sql/source/NNN_*.sql in order inside the SQL Server container.
# Run from the host with:  make db-init
# Scripts are idempotent, so re-running is safe (it also rotates login passwords to .env values).
set -euo pipefail

if [[ -x /opt/mssql-tools18/bin/sqlcmd ]]; then
  SQLCMD=(/opt/mssql-tools18/bin/sqlcmd -C)
else
  SQLCMD=(/opt/mssql-tools/bin/sqlcmd)
fi

# sqlcmd reads the password from SQLCMDPASSWORD, which keeps it out of the process list.
export SQLCMDPASSWORD="${MSSQL_SA_PASSWORD:?MSSQL_SA_PASSWORD is not set}"
: "${DEBEZIUM_DB_PASSWORD:?DEBEZIUM_DB_PASSWORD is not set}"
: "${APP_DB_PASSWORD:?APP_DB_PASSWORD is not set}"
: "${RECON_DB_PASSWORD:?RECON_DB_PASSWORD is not set}"

for script in /sql/source/[0-9][0-9][0-9]_*.sql; do
  echo ">> applying $(basename "$script")"
  "${SQLCMD[@]}" -S localhost -U sa -b -I \
    -v DEBEZIUM_DB_PASSWORD="$DEBEZIUM_DB_PASSWORD" APP_DB_PASSWORD="$APP_DB_PASSWORD" \
    RECON_DB_PASSWORD="$RECON_DB_PASSWORD" \
    -i "$script"
done
echo ">> source database ready"
