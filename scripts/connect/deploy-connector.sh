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
# A worker that accepts the connection but never answers must not hang the deploy.
curl_opts=(-sS --fail-with-body --connect-timeout 5 --max-time 60)

[[ -f "$config" ]] || { echo "Config file not found: $config" >&2; exit 1; }

echo ">> validating $name"
plugin_class=$("$py" -c 'import json,sys; print(json.load(open(sys.argv[1]))["connector.class"])' "$config")
plugin="${plugin_class##*.}"
validation=$("$py" -c 'import json,sys; c=json.load(open(sys.argv[1])); c["name"]=sys.argv[2]; print(json.dumps(c))' "$config" "$name" |
  curl "${curl_opts[@]}" -X PUT -H 'Content-Type: application/json' --data @- \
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

# Connect answers 409 while it is rebalancing: retry those, fail on anything else.
mutate() {
  local attempt code response
  # No temp file: a native Windows curl cannot open /tmp paths when MSYS_NO_PATHCONV is set.
  for attempt in 1 2 3 4 5 6; do
    response=$(curl -sS --connect-timeout 5 --max-time 60 -w '\n%{http_code}' "$@")
    code=${response##*$'\n'}
    code=${code%$'\r'}
    if ((code < 300)); then return 0; fi
    if ((code != 409)); then break; fi
    echo "Connect is rebalancing (409), retry $attempt" >&2
    sleep $((attempt * 2))
  done
  echo "Connect returned HTTP $code: ${response:0:500}" >&2
  return 1
}

echo ">> deploying $name"
mutate -X PUT -H 'Content-Type: application/json' \
  --data @"$config" "$connect_url/connectors/$name/config"
# Updating the config does not restart a task that already FAILED with the same config.
mutate -X POST "$connect_url/connectors/$name/restart?includeTasks=true&onlyFailed=true"

echo ">> waiting for $name to run the new config (up to ${timeout_seconds}s)"
# PUT returns before Connect restarts the connector, so a status read right away can still show
# the previous version as RUNNING. Success therefore needs (1) every task running the config from
# the file and (2) RUNNING on several polls in a row, so a task that fails just after start is
# caught. For the same reason FAILED only counts once it persists: it may be the old status.
"$py" - "$connect_url" "$name" "$config" "$timeout_seconds" <<'PY'
import json
import sys
import time
import urllib.error
import urllib.request

url, name, config_path, timeout = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
with open(config_path, encoding="utf-8") as f:
    wanted = json.load(f)
STABLE_POLLS, FAILED_POLLS, INTERVAL = 3, 10, 2.0


def get(path: str) -> object | None:
    """GET JSON; None while Connect cannot answer yet (404 not created, 409 rebalancing)."""
    try:
        with urllib.request.urlopen(f"{url}{path}", timeout=10) as resp:
            return json.load(resp)
    except urllib.error.HTTPError as exc:
        if exc.code in (404, 409):
            return None
        sys.exit(f"Connect returned HTTP {exc.code} for {path}: {exc.read().decode()[:500]}")
    except urllib.error.URLError as exc:
        sys.exit(f"Cannot reach Kafka Connect at {url}: {exc.reason}")


deadline, stable, failed, status = time.monotonic() + timeout, 0, 0, None
while time.monotonic() < deadline:
    tasks = get(f"/connectors/{name}/tasks") or []
    current = bool(tasks) and all(
        all(task["config"].get(k) == v for k, v in wanted.items() if k != "tasks.max")
        for task in tasks
    )
    status = get(f"/connectors/{name}/status") or {}
    states = [status.get("connector", {}).get("state")] + [x["state"] for x in status.get("tasks", [])]
    failed = failed + 1 if "FAILED" in states else 0
    if failed >= FAILED_POLLS:
        print(f"{name} FAILED:", file=sys.stderr)
        for part in [status.get("connector", {})] + status.get("tasks", []):
            if part.get("trace"):
                print(part["trace"][:2000], file=sys.stderr)
        sys.exit(1)
    ok = current and status.get("tasks") and all(s == "RUNNING" for s in states)
    stable = stable + 1 if ok else 0
    if stable >= STABLE_POLLS:
        print(f">> {name} is RUNNING with the new config")
        sys.exit(0)
    time.sleep(INTERVAL)

print(f"Timed out waiting for {name}. Last status: {json.dumps(status)[:1000]}", file=sys.stderr)
sys.exit(1)
PY
