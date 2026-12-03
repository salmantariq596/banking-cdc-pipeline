#!/usr/bin/env bash
# Create or update a Kafka Connect connector from a flat JSON config file, then wait until the
# connector and all its tasks are RUNNING.
#
#   scripts/connect/deploy-connector.sh <name> <config.json>
#
# Uses PUT /connectors/<name>/config, which creates the connector or updates it in place, so the
# command is idempotent. Secrets are not in the file: configs reference ${env:VAR}, resolved by
# the worker's EnvVarConfigProvider (see infra/docker/docker-compose.yml).
set -euo pipefail

name="${1:?usage: deploy-connector.sh <name> <config.json>}"
config="${2:?usage: deploy-connector.sh <name> <config.json>}"
connect_url="${CONNECT_URL:-http://localhost:8083}"
timeout_seconds="${CONNECT_WAIT_SECONDS:-120}"
py="${PYTHON:-python3}"  # any Python 3; the Makefile passes the project venv

[[ -f "$config" ]] || { echo "Config file not found: $config" >&2; exit 1; }

echo ">> validating $name"
plugin_class=$("$py" -c 'import json,sys; print(json.load(open(sys.argv[1]))["connector.class"])' "$config")
plugin="${plugin_class##*.}"
validation=$("$py" -c 'import json,sys; c=json.load(open(sys.argv[1])); c["name"]=sys.argv[2]; print(json.dumps(c))' "$config" "$name" |
  curl -sS --fail-with-body -X PUT -H 'Content-Type: application/json' --data @- \
    "$connect_url/connector-plugins/$plugin/config/validate")
errors=$("$py" -c 'import json,sys; print(json.load(sys.stdin)["error_count"])' <<<"$validation")
if [[ "$errors" != "0" ]]; then
  "$py" -c '
import json, sys
for c in json.load(sys.stdin)["configs"]:
    if c["value"]["errors"]:
        print(c["value"]["name"], c["value"]["errors"], file=sys.stderr)
' <<<"$validation"
  exit 1
fi

echo ">> deploying $name"
curl -sS --fail-with-body -X PUT -H 'Content-Type: application/json' \
  --data @"$config" "$connect_url/connectors/$name/config" >/dev/null

echo ">> waiting for $name to be RUNNING (up to ${timeout_seconds}s)"
deadline=$((SECONDS + timeout_seconds))
while ((SECONDS < deadline)); do
  status=$(curl -sS "$connect_url/connectors/$name/status" || true)
  state=$("$py" -c '
import json, sys
try:
    s = json.load(sys.stdin)
except ValueError:
    print("PENDING"); sys.exit()
states = [s.get("connector", {}).get("state", "PENDING")] + [t["state"] for t in s.get("tasks", [])]
if "FAILED" in states:
    print("FAILED")
elif s.get("tasks") and all(x == "RUNNING" for x in states):
    print("RUNNING")
else:
    print("PENDING")
' <<<"$status")
  case "$state" in
    RUNNING) echo ">> $name is RUNNING"; exit 0 ;;
    FAILED)
      echo "$name FAILED:" >&2
      "$py" -c '
import json, sys
s = json.load(sys.stdin)
for t in s.get("tasks", []):
    print((t.get("trace") or "")[:2000], file=sys.stderr)
' <<<"$status"
      exit 1 ;;
  esac
  sleep 2
done
echo "Timed out waiting for $name" >&2
exit 1
