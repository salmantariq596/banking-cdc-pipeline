"""Prometheus exporter for pipeline health that Kafka itself cannot report (Task 28, R-20.2).

Serves ``/metrics`` in the Prometheus text format. Every scrape reads the current state, so there
is nothing to push and nothing to lose when the exporter restarts:

* ``cdc_connector_up`` and ``cdc_connector_state``: the Debezium connector, from Kafka Connect.
* ``reconciliation_diff_pct`` and ``reconciliation_checks_failing``: the latest full-day results.
* ``data_quality_acceptance_rate`` and ``data_quality_rejected_rows``: the newest ``dq.json``.

Event totals and fraud alert counts come from kafka-exporter through recording rules instead.
No PII is read: the warehouse login is the read-only ``grafana`` role.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
import urllib.request
from collections.abc import Callable, Iterable, Mapping, Sequence
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import psycopg

from banking_cdc.config import required
from banking_cdc.logging_setup import configure_logging
from banking_cdc.monitoring.collect import CONNECTOR, connector_state

LOG = logging.getLogger(__name__)
STATES = ("RUNNING", "PAUSED", "FAILED", "UNASSIGNED", "NO_TASKS", "UNREACHABLE")

Sample = tuple[str, Mapping[str, str], float]


def escape(value: str) -> str:
    """Escape a label value as the exposition format requires."""
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def render(
    samples: Iterable[Sample], help_text: Mapping[str, str], types: Mapping[str, str]
) -> str:
    """Prometheus text format: HELP and TYPE once per metric, then its samples."""
    grouped: dict[str, list[tuple[Mapping[str, str], float]]] = {}
    for name, labels, value in samples:
        grouped.setdefault(name, []).append((labels, value))
    lines: list[str] = []
    for name, rows in grouped.items():
        lines.append(f"# HELP {name} {help_text.get(name, name)}")
        lines.append(f"# TYPE {name} {types.get(name, 'gauge')}")
        for labels, value in rows:
            tags = ",".join(f'{key}="{escape(val)}"' for key, val in sorted(labels.items()))
            lines.append(f"{name}{{{tags}}} {value}" if tags else f"{name} {value}")
    return "\n".join(lines) + "\n"


def connector_samples(state: str) -> list[Sample]:
    """One sample per known state, so an alert can tell 'FAILED' from 'unreachable'."""
    labels = {"connector": CONNECTOR}
    samples: list[Sample] = [("cdc_connector_up", labels, 1.0 if state == "RUNNING" else 0.0)]
    for known in STATES:
        samples.append(("cdc_connector_state", {**labels, "state": known}, float(state == known)))
    return samples


def fetch_connector_state(url: str) -> str:
    """The connector's state, or UNREACHABLE: an unanswered question is not a healthy one."""
    if not url.startswith(("http://", "https://")):
        raise ValueError("KAFKA_CONNECT_URL must be an http(s) URL")
    try:
        with urllib.request.urlopen(  # noqa: S310 - scheme checked above
            f"{url}/connectors/{CONNECTOR}/status", timeout=5
        ) as response:
            return connector_state(json.load(response))
    except OSError:
        return "UNREACHABLE"


def _mtime(path: Path) -> float:
    """Modification time, or 0 when a rerun removed the file after the scan listed it."""
    try:
        return path.stat().st_mtime
    except FileNotFoundError:
        return 0.0


def quality_samples(metrics_dir: Path) -> list[Sample]:
    """Acceptance rate and rejected rows per table from the newest day that has a report."""
    days = sorted(path for path in metrics_dir.glob("event_date=*") if path.is_dir())
    if not days:
        return [("data_quality_reports_present", {}, 0.0)]
    newest = days[-1] / "dq.json"
    if not newest.exists():
        # a run in progress, or one that failed after removing its old verdict (the job deletes
        # dq.json first): an older day's verdict must not stand in for it
        raise ValueError(f"no quality verdict for {days[-1].name}")
    report = json.loads(newest.read_text(encoding="utf-8"))
    day = days[-1].name.removeprefix("event_date=")
    # age of the most recent verdict for any day: a backfill of an older day is still a fresh run
    latest_write = max(_mtime(path) for path in metrics_dir.glob("event_date=*/dq.json"))
    samples: list[Sample] = [
        ("data_quality_reports_present", {}, 1.0),
        # clamped: a file's mtime can be a few ms later than time.time() on some filesystems
        ("data_quality_report_age_seconds", {}, max(0.0, time.time() - latest_write)),
    ]
    for table, table_metrics in sorted(report["tables"].items()):
        labels = {"table": table, "event_date": day}
        samples.append(("data_quality_acceptance_rate", labels, table_metrics["acceptance_pct"]))
        for rule, count in sorted(table_metrics["rejected_by_rule"].items()):
            samples.append(("data_quality_rejected_rows", {**labels, "rule": rule}, float(count)))
    return samples


def reconciliation_samples(connection: Any) -> list[Sample]:
    """The worst difference per layer and table for the newest check date, and failing checks."""
    samples: list[Sample] = []
    rows = connection.execute(
        "SELECT layer, table_name, max(diff_pct) FROM reconciliation.vw_latest_rec_status "
        "WHERE check_date = (SELECT max(check_date) FROM reconciliation.vw_latest_rec_status) "
        "GROUP BY layer, table_name"
    ).fetchall()
    for layer, table, diff in rows:
        labels = {"layer": str(layer), "table": str(table)}
        samples.append(("reconciliation_diff_pct", labels, float(diff or 0)))
    failing = connection.execute(
        "SELECT count(*) FROM reconciliation.vw_latest_rec_status "
        "WHERE status <> 'PASS' AND check_date >= current_date - 7"
    ).fetchone()
    samples.append(("reconciliation_checks_failing", {}, float(failing[0])))
    return samples


def collect(
    connect_url: str, metrics_dir: Path, connect_warehouse: Callable[[], Any]
) -> list[Sample]:
    """All samples. A source that cannot be read is reported through ``pipeline_source_up``."""
    samples = connector_samples(fetch_connector_state(connect_url))
    sources: dict[str, Callable[[], list[Sample]]] = {
        "quality": lambda: quality_samples(metrics_dir),
        "reconciliation": lambda: _from_warehouse(connect_warehouse),
    }
    for name, read in sources.items():
        try:
            samples += read()
            samples.append(("pipeline_source_up", {"source": name}, 1.0))
        except (OSError, ValueError, KeyError, psycopg.Error):
            LOG.exception("could not read %s", name)
            samples.append(("pipeline_source_up", {"source": name}, 0.0))
    return samples


def _from_warehouse(connect_warehouse: Callable[[], Any]) -> list[Sample]:
    with connect_warehouse() as connection:
        return reconciliation_samples(connection)


HELP = {
    "cdc_connector_up": "1 when the Debezium connector and all its tasks are RUNNING.",
    "cdc_connector_state": "1 for the connector's current state, 0 for the others.",
    "reconciliation_diff_pct": "Largest difference in percent for the newest check date.",
    "reconciliation_checks_failing": "Latest checks of the last 7 days that are not PASS.",
    "data_quality_acceptance_rate": "Share of rows accepted by data quality, in percent.",
    "data_quality_rejected_rows": "Rows rejected by data quality, per rule.",
    "data_quality_reports_present": "1 once at least one data quality verdict exists.",
    "data_quality_report_age_seconds": "Seconds since the newest data quality verdict was written.",
    "pipeline_source_up": "1 when the exporter could read this source on the last scrape.",
}


def make_handler(read_samples: Callable[[], Sequence[Sample]]) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path != "/metrics":
                self.send_error(404)
                return
            body = render(read_samples(), HELP, {}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            LOG.debug(format, *args)

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=9400)
    parser.add_argument("--dq", default="/data/dq")
    args = parser.parse_args()
    configure_logging()
    env = os.environ
    password = required("GRAFANA_DB_PASSWORD")

    def connect() -> Any:
        return psycopg.connect(
            host=env.get("POSTGRES_HOST", "postgres"),
            port=env.get("POSTGRES_PORT", "5432"),
            dbname=required("POSTGRES_DB"),
            user="grafana",
            password=password,
            connect_timeout=5,
            # a blocked query must end inside the scrape budget, not hold a connection for ever
            options="-c statement_timeout=8000 -c lock_timeout=3000",
        )

    url = env.get("KAFKA_CONNECT_URL", "http://kafka-connect:8083")

    def read() -> list[Sample]:
        return collect(url, Path(args.dq), connect)

    ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(read)).serve_forever()  # noqa: S104


if __name__ == "__main__":
    main()
