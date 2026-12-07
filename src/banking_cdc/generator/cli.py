"""Command-line entry points: ``banking-seed`` and ``banking-simulate``."""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading
from collections.abc import Callable, Sequence
from datetime import date
from pathlib import Path

from banking_cdc.config import ConfigError, SqlServerSettings, load_env_file
from banking_cdc.generator.gateway import BankingGateway
from banking_cdc.generator.memory import InMemoryBank
from banking_cdc.generator.seeding import SeedAbortedError, SeedConfig, run_seed
from banking_cdc.generator.simulator import Simulator, SimulatorConfig
from banking_cdc.logging_setup import configure_logging

logger = logging.getLogger("banking_cdc.cli")


def _gateway_factory(dry_run: bool) -> Callable[[], BankingGateway]:
    if dry_run:
        bank = InMemoryBank()
        return lambda: bank
    from banking_cdc.generator.sqlserver import SqlServerGateway  # needs pymssql

    settings = SqlServerSettings.from_env()
    return lambda: SqlServerGateway(settings)


def _common(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--seed", type=int, default=None, help="random seed (default GENERATOR_SEED or 42)"
    )
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument(
        "--dry-run", action="store_true", help="use the in-memory bank, no database"
    )
    parser.add_argument("--log-level", default="INFO")


def _seed_value(arg: int | None) -> int:
    import os

    return arg if arg is not None else int(os.environ.get("GENERATOR_SEED", "42"))


def seed_main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Load customers, accounts and transaction history."
    )
    _common(parser)
    parser.add_argument("--customers", type=int, default=10_000)
    parser.add_argument("--accounts", type=int, default=20_000)
    parser.add_argument("--days", type=int, default=90)
    parser.add_argument("--min-per-day", type=int, default=1_000)
    parser.add_argument("--max-per-day", type=int, default=5_000)
    parser.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=None,
        help="history ends before this UTC date (default today); fix it to make re-runs resumable",
    )
    parser.add_argument(
        "--commit-every",
        type=int,
        default=500,
        help="operations per database transaction (default 500); 1 commits each operation",
    )
    args = parser.parse_args(argv)
    configure_logging(args.log_level)
    load_env_file(args.env_file)

    try:
        config = SeedConfig(
            customers=args.customers,
            accounts=args.accounts,
            days=args.days,
            min_per_day=args.min_per_day,
            max_per_day=args.max_per_day,
            seed=_seed_value(args.seed),
            end_date=args.end_date,
            commit_every=args.commit_every,
        )
        gateway = _gateway_factory(args.dry_run)()
    except (ConfigError, ValueError) as exc:
        logger.error("invalid configuration", extra={"error": str(exc)})
        return 2

    try:
        report = run_seed(gateway, config)
    except SeedAbortedError as exc:
        logger.error("seed aborted", extra={"error": str(exc)})
        return 1
    finally:
        gateway.close()

    summary = {
        "customers": report.customers,
        "accounts": report.accounts,
        "operations": dict(report.operations),
        "replays": report.replays,
        "rejections": {str(k): v for k, v in report.rejections.items()},
        "elapsed_seconds": report.elapsed_seconds,
    }
    print(json.dumps(summary, indent=2))
    # A planned operation should never be rejected on a fresh database.
    return 1 if report.rejections else 0


def simulate_main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Simulate live banking activity at a target TPS.")
    _common(parser)
    parser.add_argument("--tps", type=float, default=100.0)
    parser.add_argument("--duration", type=float, default=60.0, help="seconds; 0 = until Ctrl+C")
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--contact-update-ratio", type=float, default=0.02)
    args = parser.parse_args(argv)
    configure_logging(args.log_level)
    load_env_file(args.env_file)

    try:
        config = SimulatorConfig(
            tps=args.tps,
            duration_seconds=args.duration or None,
            workers=args.workers,
            seed=_seed_value(args.seed),
            contact_update_ratio=args.contact_update_ratio,
        )
        factory = _gateway_factory(args.dry_run)
    except (ConfigError, ValueError) as exc:
        logger.error("invalid configuration", extra={"error": str(exc)})
        return 2

    if args.dry_run:
        # Give the in-memory bank something to work with.
        run_seed(
            factory(),
            SeedConfig(customers=200, accounts=400, days=1, min_per_day=10, max_per_day=10),
        )

    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    stats = Simulator(factory, config).run(stop)

    summary = {
        "target_tps": config.tps,
        "achieved_tps": round(stats.achieved_tps, 1),
        "elapsed_seconds": stats.elapsed_seconds,
        "succeeded": dict(stats.succeeded),
        "rejected_by_code": {str(k): v for k, v in stats.rejected.items()},
        "infrastructure_errors": stats.infrastructure_errors,
        "latency_ms_p50": round(stats.latency_percentile(50), 2),
        "latency_ms_p95": round(stats.latency_percentile(95), 2),
    }
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(seed_main())
