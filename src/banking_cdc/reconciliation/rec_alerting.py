"""Alerts for reconciliation results (R-9.5, R-10.5, R-12.3).

Every check that is not PASS alerts. Delivery is best effort: a broken webhook or mail server is
logged and never changes the result of a run.
"""

from __future__ import annotations

import http.client
import json
import logging
import smtplib
import ssl
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from decimal import Decimal
from email.message import EmailMessage

from banking_cdc.reconciliation.checks import FAIL, PASS, Check

LOG = logging.getLogger(__name__)
CRITICAL_PCT = Decimal(5)

Handler = Callable[[str], None]


def severity(check: Check) -> str | None:
    """CRITICAL above 5 % difference; any other failure or unproven window is a WARNING."""
    if check.status == PASS:
        return None
    if check.status == FAIL and check.diff_pct > CRITICAL_PCT:
        return "CRITICAL"
    return "WARNING"


def message(check: Check) -> str:
    return (
        f"{severity(check)} reconciliation layer {check.layer} {check.name} "
        f"{check.check_date}: {check.status}, difference {check.diff_pct}%"
    )


def render(checks: Sequence[Check], links: Mapping[str, str]) -> str:
    lines = [message(check) for check in checks if severity(check)]
    if lines:
        lines += [f"{name}: {url}" for name, url in links.items() if url]
    return "\n".join(lines)


def slack_handler(url: str, opener: Callable[..., object] = urllib.request.urlopen) -> Handler:
    """Post to a Slack incoming webhook. The URL is a secret: it is never logged."""
    if not url.startswith("https://"):
        raise ValueError("REC_SLACK_WEBHOOK_URL must be an https URL")

    def send(text: str) -> None:
        request = urllib.request.Request(  # noqa: S310 - scheme checked above
            url,
            data=json.dumps({"text": text}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        opener(request, timeout=10)

    return send


def email_handler(
    env: Mapping[str, str], smtp: Callable[..., smtplib.SMTP] = smtplib.SMTP
) -> Handler:
    """Mail through ``REC_SMTP_HOST``, with STARTTLS and a login when a user is set."""

    def send(text: str) -> None:
        mail = EmailMessage()
        mail["Subject"] = "Reconciliation alert"
        mail["From"] = env.get("REC_ALERT_FROM", "reconciliation@localhost")
        mail["To"] = env["REC_ALERT_TO"]
        mail.set_content(text)
        with smtp(env["REC_SMTP_HOST"], int(env.get("REC_SMTP_PORT", "25")), timeout=10) as server:
            if env.get("REC_SMTP_USER"):
                server.starttls(context=ssl.create_default_context())
                server.login(env["REC_SMTP_USER"], env.get("REC_SMTP_PASSWORD", ""))
            server.send_message(mail)

    return send


def handlers_from_env(env: Mapping[str, str]) -> list[Handler]:
    handlers: list[Handler] = []
    if env.get("REC_SLACK_WEBHOOK_URL"):
        try:
            handlers.append(slack_handler(env["REC_SLACK_WEBHOOK_URL"]))
        except ValueError as error:
            LOG.error("slack alerts are off: %s", error)  # the message holds no part of the URL
    if env.get("REC_SMTP_HOST") and env.get("REC_ALERT_TO"):
        handlers.append(email_handler(env))
    return handlers


def alert(checks: Sequence[Check], env: Mapping[str, str], handlers: Sequence[Handler]) -> str:
    """Log the alert and hand the text to each handler; returns the text."""
    links = {
        "dashboard": env.get("REC_DASHBOARD_URL", ""),
        "runbook": env.get("REC_RUNBOOK_URL", ""),
    }
    text = render(checks, links)
    if not text:
        return text
    LOG.error("%s", text)
    for handler in handlers:
        try:
            handler(text)
        except (OSError, smtplib.SMTPException, http.client.HTTPException, ValueError) as error:
            LOG.error("alert delivery failed: %s", type(error).__name__)
    return text
