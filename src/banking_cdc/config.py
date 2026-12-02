"""Configuration loaded from environment variables, validated at startup."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


class ConfigError(RuntimeError):
    """Raised when required configuration is missing or invalid."""


def load_env_file(path: Path) -> None:
    """Load ``KEY=VALUE`` lines from ``path`` into ``os.environ`` without overriding set values.

    Deliberately minimal: no interpolation and no inline comments, because generated passwords
    may contain ``#``. Missing files are ignored so CI can rely on real environment variables.
    """
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        os.environ.setdefault(key, value)


def _required(name: str) -> str:
    value = os.environ.get(name, "")
    if not value or value.startswith("CHANGE_ME"):
        raise ConfigError(f"Environment variable {name} is not set (see .env.example)")
    return value


@dataclass(frozen=True, slots=True)
class SqlServerSettings:
    """Connection settings for the source database (application login)."""

    host: str
    port: int
    database: str
    user: str
    password: str

    @classmethod
    def from_env(cls) -> SqlServerSettings:
        port_text = os.environ.get("SQL_PORT", "1433")
        if not port_text.isdigit():
            raise ConfigError(f"SQL_PORT must be an integer, got {port_text!r}")
        return cls(
            host=os.environ.get("SQL_HOST", "localhost"),
            port=int(port_text),
            database=os.environ.get("SQL_DATABASE", "BankingDB"),
            user=os.environ.get("APP_DB_USER", "banking_app"),
            password=_required("APP_DB_PASSWORD"),
        )

    def __repr__(self) -> str:  # never print the password
        return (
            f"SqlServerSettings(host={self.host!r}, port={self.port}, "
            f"database={self.database!r}, user={self.user!r}, password='***')"
        )
