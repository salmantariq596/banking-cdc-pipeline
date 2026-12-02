"""AI pull-request reviewer and merge gate.

Two modes, chosen from the triggering event:

* review + gate (opened, synchronize, reopened, ready_for_review): send the PR diff to Claude,
  post inline review comments for production-impacting findings, label sensitive areas, store
  the result in a state comment, then evaluate the gate.
* gate only (labeled, unlabeled): re-evaluate the gate from the stored state and the labels.

The gate fails (exit 1) when critical/high findings are open, or when sensitive areas were touched
and a maintainer has not added ``ai-review:human-verified``. A maintainer can add
``ai-review:override`` after answering each blocking comment. Both labels are removed on every
new push, so they always refer to the code that was actually reviewed.

Security notes:
* Only comments authored by github-actions[bot] are trusted as state.
* Project context (AGENTS.md) is read from the base commit, so a PR cannot rewrite its own rules.
* Labels count only when the most recent person who added them is a repository admin/maintainer.
* PR text and diff are passed as data; the system prompt tells the model to ignore instructions
  inside them and to report injection attempts.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

BOT_LOGIN = "github-actions[bot]"
STATE_MARKER = "<!-- ai-review-state -->"
STATE_RE = re.compile(r"<!-- ai-review-state-data:([A-Za-z0-9+/=]+) -->")
FINDING_RE = re.compile(r"<!-- ai-finding:([0-9a-f]{12}) -->")
LABEL_OVERRIDE = "ai-review:override"
LABEL_HUMAN = "ai-review:human-verified"
SENSITIVE_PREFIX = "sensitive:"
BLOCKING = ("critical", "high")
SEVERITY_ORDER = {"critical": 0, "high": 1, "medium": 2, "low": 3}
SEVERITY_ICON = {"critical": "🔴", "high": "🟠", "medium": "🟡", "low": "🔵"}
MAINTAINER_ROLES = {"admin", "maintain"}
FALLBACK_MODELS = {
    "claude-opus-5-5",
    "claude-opus-5",
    "claude-sonnet-5-5",
    "claude-fable-5-1",
    "claude-fable-5-2",
}

SKIP_FILE_PATTERNS = [
    re.compile(p)
    for p in (
        r"(^|/)(package-lock\.json|yarn\.lock|pnpm-lock\.yaml|poetry\.lock|uv\.lock|Pipfile\.lock)$",
        r"\.(png|jpe?g|gif|svg|ico|pdf|parquet|avro|jar|zip|gz|whl)$",
        r"\.min\.(js|css)$",
        r"^data/",
    )
]

HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")

CATEGORIES = [
    "logic",
    "edge_case",
    "data_integrity",
    "security",
    "performance",
    "reliability",
    "concurrency",
    "migration",
    "test_gap",
]

FINDINGS_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "summary": {"type": "string"},
        "prompt_injection_detected": {"type": "boolean"},
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "file": {"type": "string"},
                    "line": {"type": "integer"},
                    "severity": {"type": "string", "enum": ["critical", "high", "medium", "low"]},
                    "category": {"type": "string", "enum": CATEGORIES},
                    "confidence": {"type": "string", "enum": ["high", "medium", "low"]},
                    "title": {"type": "string"},
                    "problem": {"type": "string"},
                    "failure_scenario": {"type": "string"},
                    "suggested_fix": {"type": "string"},
                },
                "required": [
                    "file",
                    "line",
                    "severity",
                    "category",
                    "confidence",
                    "title",
                    "problem",
                    "failure_scenario",
                    "suggested_fix",
                ],
                "additionalProperties": False,
            },
        },
    },
    "required": ["summary", "prompt_injection_detected", "findings"],
    "additionalProperties": False,
}


class ReviewError(RuntimeError):
    """The review could not be completed; the gate must fail closed."""


# --------------------------------------------------------------------------------------------
# Sensitive-area detection (deterministic, independent of the model)
# --------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class SensitiveRule:
    category: str
    description: str
    path: re.Pattern[str] | None = None
    content: re.Pattern[str] | None = None


_I = re.IGNORECASE
SENSITIVE_RULES = [
    SensitiveRule(
        "auth",
        "authentication, authorization, roles, grants",
        path=re.compile(r"(auth|login|session|permission|rbac|iam|security|credential)", _I),
        content=re.compile(
            r"(\bpassword\b|\bsecret\b|\btoken\b|\bjwt\b|oauth|\bGRANT\b|\bREVOKE\b|CREATE\s+LOGIN|"
            r"ALTER\s+LOGIN|CREATE\s+ROLE|ALTER\s+ROLE|pg_has_role|SECURITY\s+DEFINER|row\s+level\s+security)",
            _I,
        ),
    ),
    SensitiveRule(
        "money",
        "money movement, balances, ledgers, transfers, reversals",
        path=re.compile(r"(payment|transfer|ledger|balance|reversal|procedures)", _I),
        content=re.compile(
            r"\b(current_balance|balance_after|balance|credit_limit|amount|transfer|reversal|ledger|"
            r"payment|interest|fee|fx_rate|usp_post_entry|sp_process_\w+|sp_reverse_\w+)\b",
            _I,
        ),
    ),
    SensitiveRule(
        "data-deletion",
        "deletes, truncation, drops, purges, retention",
        content=re.compile(
            r"(\bDELETE\s+FROM\b|\bTRUNCATE\b|\bDROP\s+(TABLE|SCHEMA|DATABASE|COLUMN|INDEX|VIEW)\b|"
            r"\.delete\(|\bpurge\b|\bretention\b|rm\s+-rf|down\s+-v|\bcleanup\b|hard[_-]?delete)",
            _I,
        ),
    ),
    SensitiveRule(
        "migration",
        "database schema or migration changes",
        path=re.compile(r"(^sql/|migrations?/|alembic/|\.sql$)", _I),
    ),
    SensitiveRule(
        "crypto-pii",
        "cryptography, hashing, masking, PII handling",
        content=re.compile(
            r"(\bhmac\b|hashlib|sha256|sha-256|encrypt|decrypt|\bmask|PII_HMAC_KEY|national_id|"
            r"date_of_birth|phone_number|\bssn\b)",
            _I,
        ),
    ),
    SensitiveRule(
        "ci-cd",
        "CI/CD, build, deployment and infrastructure configuration",
        path=re.compile(
            r"(^\.github/|Dockerfile|docker-compose|^Makefile$|^infra/|^scripts/github/|\.tf$)", _I
        ),
    ),
]


@dataclass
class ChangedFile:
    filename: str
    status: str
    patch: str
    additions: int
    deletions: int
    annotated: str = ""
    commentable: set[int] = field(default_factory=set)

    @property
    def changed_lines(self) -> list[str]:
        return [
            line[1:]
            for line in self.patch.splitlines()
            if line[:1] in {"+", "-"} and not line.startswith(("+++", "---"))
        ]


def annotate_patch(patch: str) -> tuple[str, set[int]]:
    """Prefix each diff line with its new-file line number; return the commentable line set."""
    out: list[str] = []
    commentable: set[int] = set()
    new_line = 0
    for raw in patch.splitlines():
        hunk = HUNK_RE.match(raw)
        if hunk:
            new_line = int(hunk.group(1))
            out.append(raw)
        elif raw.startswith("\\"):
            continue  # "\ No newline at end of file"
        elif raw.startswith("+"):
            out.append(f"+{new_line:5d} | {raw[1:]}")
            commentable.add(new_line)
            new_line += 1
        elif raw.startswith("-"):
            out.append(f"-      | {raw[1:]}")
        else:
            out.append(f" {new_line:5d} | {raw[1:]}")
            commentable.add(new_line)
            new_line += 1
    return "\n".join(out), commentable


def detect_sensitive(files: list[ChangedFile]) -> dict[str, list[str]]:
    """Return ``{category: [files]}`` for every sensitive rule a changed file matches."""
    hits: dict[str, list[str]] = {}
    for f in files:
        changed = "\n".join(f.changed_lines)
        for rule in SENSITIVE_RULES:
            matched = bool(rule.path and rule.path.search(f.filename)) or bool(
                rule.content and rule.content.search(changed)
            )
            if matched:
                hits.setdefault(rule.category, []).append(f.filename)
    return hits


def should_skip(filename: str) -> bool:
    return any(p.search(filename) for p in SKIP_FILE_PATTERNS)


# --------------------------------------------------------------------------------------------
# Findings and state
# --------------------------------------------------------------------------------------------


@dataclass
class Finding:
    file: str
    line: int
    severity: str
    category: str
    confidence: str
    title: str
    problem: str
    failure_scenario: str
    suggested_fix: str
    placed: bool = True

    @property
    def key(self) -> str:
        raw = f"{self.file}|{self.category}|{self.title.strip().lower()}"
        return hashlib.sha256(raw.encode()).hexdigest()[:12]

    @property
    def blocking(self) -> bool:
        return self.severity in BLOCKING


@dataclass
class ReviewState:
    head_sha: str
    model: str
    findings: list[Finding]
    sensitive: dict[str, list[str]]
    summary: str = ""
    error: str = ""

    def to_comment(self) -> str:
        payload = json.dumps(
            {
                "head_sha": self.head_sha,
                "model": self.model,
                "findings": [asdict(f) for f in self.findings],
                "sensitive": self.sensitive,
                "summary": self.summary,
                "error": self.error,
            }
        )
        encoded = base64.b64encode(payload.encode()).decode()
        return f"{STATE_MARKER}\n{render_state(self)}\n<!-- ai-review-state-data:{encoded} -->\n"

    @classmethod
    def from_comment(cls, body: str) -> ReviewState | None:
        match = STATE_RE.search(body)
        if not match:
            return None
        data = json.loads(base64.b64decode(match.group(1)))
        return cls(
            head_sha=data["head_sha"],
            model=data.get("model", ""),
            findings=[Finding(**f) for f in data.get("findings", [])],
            sensitive=data.get("sensitive", {}),
            summary=data.get("summary", ""),
            error=data.get("error", ""),
        )


def normalize_findings(raw: list[dict[str, Any]], files: dict[str, ChangedFile]) -> list[Finding]:
    """Drop low-confidence findings and findings on files outside the review; mark placement."""
    result: dict[str, Finding] = {}
    for item in raw:
        if item.get("confidence") == "low":
            continue
        changed = files.get(item.get("file", ""))
        if changed is None:
            continue
        finding = Finding(
            **{k: item[k] for k in FINDINGS_SCHEMA["properties"]["findings"]["items"]["required"]}
        )
        finding.placed = finding.line in changed.commentable
        result.setdefault(finding.key, finding)
    return sorted(result.values(), key=lambda f: (SEVERITY_ORDER[f.severity], f.file, f.line))


@dataclass
class GateResult:
    passed: bool
    reasons: list[str]
    notes: list[str]


def evaluate_gate(state: ReviewState | None, head_sha: str, trusted_labels: set[str]) -> GateResult:
    """Decide whether the PR may merge. Fails closed."""
    notes: list[str] = []
    override = LABEL_OVERRIDE in trusted_labels
    if state is None or state.head_sha != head_sha:
        reason = "AI review has not completed for the current commit."
        if override:
            return GateResult(True, [], [f"{reason} Passed by maintainer override."])
        return GateResult(False, [reason], notes)
    if state.error:
        if override:
            return GateResult(
                True, [], [f"Review error ({state.error}); passed by maintainer override."]
            )
        return GateResult(False, [f"AI review failed: {state.error}"], notes)

    reasons: list[str] = []
    blocking = [f for f in state.findings if f.blocking]
    if blocking:
        if override:
            notes.append(f"{len(blocking)} blocking finding(s) overridden by a maintainer.")
        else:
            reasons.append(
                f"{len(blocking)} blocking finding(s) (critical/high). Fix and push, or reply "
                f"to each comment and have a maintainer add `{LABEL_OVERRIDE}`."
            )
    if state.sensitive and LABEL_HUMAN not in trusted_labels:
        areas = ", ".join(sorted(state.sensitive))
        reasons.append(
            f"Sensitive areas changed ({areas}). A maintainer must review and add `{LABEL_HUMAN}`."
        )
    return GateResult(not reasons, reasons, notes)


# --------------------------------------------------------------------------------------------
# Rendering
# --------------------------------------------------------------------------------------------


def render_finding(f: Finding) -> str:
    return (
        f"{SEVERITY_ICON[f.severity]} **{f.severity.upper()} · {f.category}**: {f.title}\n\n"
        f"{f.problem}\n\n"
        f"**Failure scenario:** {f.failure_scenario}\n\n"
        f"**Suggested fix:** {f.suggested_fix}\n\n"
        f"<sub>AI review · confidence {f.confidence} · "
        f"{'blocks merge' if f.blocking else 'does not block merge'}. "
        f"Fix it, or reply with your reasoning, then resolve this conversation.</sub>\n"
        f"<!-- ai-finding:{f.key} -->"
    )


def render_state(state: ReviewState) -> str:
    blocking = [f for f in state.findings if f.blocking]
    other = [f for f in state.findings if not f.blocking]
    lines = ["## 🤖 AI review", ""]
    if state.error:
        lines.append(f"⚠️ **Review failed:** {state.error}")
    elif blocking:
        lines.append(f"❌ **{len(blocking)} blocking** and {len(other)} non-blocking finding(s).")
    else:
        lines.append(f"✅ **No blocking findings.** {len(other)} non-blocking finding(s).")
    lines += ["", f"Commit `{state.head_sha[:10]}` · model `{state.model}`", ""]
    if state.summary:
        lines += [state.summary, ""]
    if state.findings:
        lines += ["| Severity | Location | Finding |", "|---|---|---|"]
        for f in state.findings:
            where = f"`{f.file}:{f.line}`" + ("" if f.placed else " (not on a diff line)")
            title = f.title.replace("|", "\\|")
            lines.append(f"| {SEVERITY_ICON[f.severity]} {f.severity} | {where} | {title} |")
        lines.append("")
        unplaced = [f for f in state.findings if not f.placed]
        for f in unplaced:
            lines += [
                f"<details><summary>{f.file}:{f.line}: {f.title}</summary>",
                "",
                render_finding(f),
                "</details>",
                "",
            ]
    if state.sensitive:
        lines += [
            "**Sensitive areas touched** (need `ai-review:human-verified` from a maintainer):",
            "",
        ]
        for category, files in sorted(state.sensitive.items()):
            shown = ", ".join(f"`{name}`" for name in files[:5])
            more = f" and {len(files) - 5} more" if len(files) > 5 else ""
            lines.append(f"- **{category}**: {shown}{more}")
        lines.append("")
    lines += [
        "<sub>Blocking = critical/high. Resolve every inline conversation before merging. "
        f"New commits are re-reviewed and remove `{LABEL_OVERRIDE}` / `{LABEL_HUMAN}`.</sub>",
    ]
    return "\n".join(lines)


# --------------------------------------------------------------------------------------------
# GitHub API (stdlib only)
# --------------------------------------------------------------------------------------------


class GitHub:
    def __init__(self, token: str, repo: str, api: str = "https://api.github.com") -> None:
        self._token = token
        self.repo = repo
        self._api = api.rstrip("/")

    def request(self, method: str, path: str, body: Any = None, accept: str | None = None) -> Any:
        url = path if path.startswith("http") else f"{self._api}{path}"
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)  # noqa: S310 - fixed https API
        req.add_header("Authorization", f"Bearer {self._token}")
        req.add_header("Accept", accept or "application/vnd.github+json")
        req.add_header("X-GitHub-Api-Version", "2022-11-28")
        if data is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:  # noqa: S310
                raw = resp.read()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode(errors="replace")[:500]
            raise RuntimeError(f"GitHub {method} {path} -> {exc.code}: {detail}") from exc

    def paginate(self, path: str) -> list[Any]:
        items: list[Any] = []
        sep = "&" if "?" in path else "?"
        page = 1
        while True:
            batch = self.request("GET", f"{path}{sep}per_page=100&page={page}")
            if not batch:
                return items
            items.extend(batch)
            if len(batch) < 100:
                return items
            page += 1

    # --- convenience -------------------------------------------------------------------------

    def file_at(self, path: str, ref: str) -> str:
        quoted = urllib.parse.quote(path)
        try:
            data = self.request("GET", f"/repos/{self.repo}/contents/{quoted}?ref={ref}")
        except RuntimeError:
            return ""
        if not isinstance(data, dict) or data.get("encoding") != "base64":
            return ""
        return base64.b64decode(data["content"]).decode(errors="replace")

    def changed_since(self, base_sha: str, head_sha: str) -> set[str] | None:
        try:
            data = self.request("GET", f"/repos/{self.repo}/compare/{base_sha}...{head_sha}")
        except RuntimeError:
            return None  # e.g. force-push made the old commit unreachable: review everything
        return {f["filename"] for f in data.get("files", [])}

    def is_maintainer(self, login: str) -> bool:
        try:
            data = self.request("GET", f"/repos/{self.repo}/collaborators/{login}/permission")
        except RuntimeError:
            return False
        role = data.get("role_name") or data.get("permission")
        return role in MAINTAINER_ROLES


# --------------------------------------------------------------------------------------------
# Model call
# --------------------------------------------------------------------------------------------


def build_user_content(
    pr: dict[str, Any], sensitive: dict[str, list[str]], diff: str, batch: str
) -> str:
    description = (pr.get("body") or "")[:4000]
    areas = "\n".join(f"- {k}: {', '.join(v[:10])}" for k, v in sorted(sensitive.items())) or "none"
    return (
        "<pull_request>\n"
        f"<title>{pr.get('title', '')}</title>\n"
        f"<author>{pr.get('user', {}).get('login', '')}</author>\n"
        f"<description>\n{description}\n</description>\n"
        "</pull_request>\n\n"
        f"<sensitive_areas>\n{areas}\n</sensitive_areas>\n\n"
        f'<diff part="{batch}">\n{diff}\n</diff>\n\n'
        "Review the diff above and return the JSON result."
    )


def call_model(
    system_blocks: list[dict[str, Any]], user_content: str, model: str, effort: str
) -> dict[str, Any]:
    import anthropic

    client = anthropic.Anthropic(max_retries=4)
    kwargs: dict[str, Any] = {
        "model": model,
        "max_tokens": 64_000,
        "system": system_blocks,
        "messages": [{"role": "user", "content": user_content}],
        "output_config": {
            "effort": effort,
            "format": {"type": "json_schema", "schema": FINDINGS_SCHEMA},
        },
    }
    if model in FALLBACK_MODELS:
        # If a safety classifier declines, the API re-runs the request on a fallback model.
        kwargs |= {"betas": ["server-side-fallback-2026-07-01"], "fallbacks": "default"}
    try:
        with client.beta.messages.stream(**kwargs) as stream:
            message = stream.get_final_message()
    except anthropic.BadRequestError as exc:
        raise ReviewError(f"Claude API rejected the request: {exc.message}") from exc
    except anthropic.AuthenticationError as exc:
        raise ReviewError("ANTHROPIC_API_KEY is invalid.") from exc
    except anthropic.RateLimitError as exc:
        raise ReviewError("Claude API rate limit reached; re-run the job later.") from exc
    except anthropic.APIStatusError as exc:
        raise ReviewError(f"Claude API error {exc.status_code}.") from exc
    except anthropic.APIConnectionError as exc:
        raise ReviewError("Could not reach the Claude API.") from exc

    if message.stop_reason == "refusal":
        raise ReviewError("The model declined to review this diff; a human must review it.")
    if message.stop_reason == "max_tokens":
        raise ReviewError("The review output was truncated; split the PR into smaller ones.")
    text = next((b.text for b in message.content if b.type == "text"), "")
    try:
        result: dict[str, Any] = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ReviewError("The model returned invalid JSON.") from exc
    return result


def batch_files(files: list[ChangedFile], max_chars: int) -> list[list[ChangedFile]]:
    """Group files into batches whose annotated diff fits ``max_chars``."""
    batches: list[list[ChangedFile]] = []
    current: list[ChangedFile] = []
    size = 0
    for f in files:
        block = len(f.annotated) + len(f.filename) + 64
        if block > max_chars:
            raise ReviewError(
                f"{f.filename} has a diff larger than {max_chars} characters; split this PR."
            )
        if current and size + block > max_chars:
            batches.append(current)
            current, size = [], 0
        current.append(f)
        size += block
    if current:
        batches.append(current)
    return batches


# --------------------------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------------------------


def load_state(gh: GitHub, number: int) -> tuple[ReviewState | None, int | None]:
    for comment in reversed(gh.paginate(f"/repos/{gh.repo}/issues/{number}/comments")):
        if comment.get("user", {}).get("login") != BOT_LOGIN:
            continue  # never trust state written by anyone else
        state = ReviewState.from_comment(comment.get("body", ""))
        if state is not None:
            return state, comment["id"]
    return None, None


def save_state(gh: GitHub, number: int, state: ReviewState, comment_id: int | None) -> None:
    body = state.to_comment()
    if comment_id is None:
        gh.request("POST", f"/repos/{gh.repo}/issues/{number}/comments", {"body": body})
    else:
        gh.request("PATCH", f"/repos/{gh.repo}/issues/comments/{comment_id}", {"body": body})


def trusted_labels(gh: GitHub, number: int, labels: set[str]) -> set[str]:
    """Keep our control labels only if the last person to add them is a maintainer."""
    ours = labels & {LABEL_OVERRIDE, LABEL_HUMAN}
    if not ours:
        return set()
    last_actor: dict[str, str] = {}
    for event in gh.paginate(f"/repos/{gh.repo}/issues/{number}/events"):
        if event.get("event") == "labeled" and event.get("label", {}).get("name") in ours:
            last_actor[event["label"]["name"]] = event.get("actor", {}).get("login", "")
    return {
        label for label in ours if last_actor.get(label) and gh.is_maintainer(last_actor[label])
    }


def sync_labels(
    gh: GitHub, number: int, current: set[str], wanted_sensitive: set[str], drop_control: bool
) -> set[str]:
    remove = {label for label in current if label.startswith(SENSITIVE_PREFIX)} - wanted_sensitive
    if drop_control:
        remove |= current & {LABEL_OVERRIDE, LABEL_HUMAN}
    for label in sorted(remove):
        quoted = urllib.parse.quote(label, safe="")
        gh.request("DELETE", f"/repos/{gh.repo}/issues/{number}/labels/{quoted}")
    add = sorted(wanted_sensitive - current)
    if add:
        gh.request("POST", f"/repos/{gh.repo}/issues/{number}/labels", {"labels": add})
    return (current - remove) | set(add)


def run_review(
    gh: GitHub, pr: dict[str, Any], config: dict[str, Any], previous: ReviewState | None
) -> ReviewState:
    number, head_sha = pr["number"], pr["head"]["sha"]
    files: list[ChangedFile] = []
    for item in gh.paginate(f"/repos/{gh.repo}/pulls/{number}/files"):
        if should_skip(item["filename"]) or not item.get("patch"):
            continue
        changed = ChangedFile(
            item["filename"], item["status"], item["patch"], item["additions"], item["deletions"]
        )
        changed.annotated, changed.commentable = annotate_patch(changed.patch)
        files.append(changed)
    by_name = {f.filename: f for f in files}
    sensitive = detect_sensitive(files)

    # Incremental review: only files changed since the last reviewed commit; keep earlier
    # findings for files that did not change and are still part of the PR.
    to_review = files
    kept: list[Finding] = []
    if previous and not previous.error and previous.head_sha != head_sha:
        since = gh.changed_since(previous.head_sha, head_sha)
        if since is not None:
            to_review = [f for f in files if f.filename in since]
            kept = [f for f in previous.findings if f.file in by_name and f.file not in since]
    elif previous and previous.head_sha == head_sha and not previous.error:
        to_review, kept = [], previous.findings

    if not config["api_key"]:
        return ReviewState(
            head_sha,
            config["model"],
            kept,
            sensitive,
            error=(
                "ANTHROPIC_API_KEY is not available: the repository secret is not set, or "
                "this PR comes from a fork (forks do not receive secrets). A maintainer must "
                "review manually and add the override label."
            ),
        )

    system_blocks = [{"type": "text", "text": config["prompt"]}]
    if config["context"]:
        system_blocks.append(
            {"type": "text", "text": f"<project_context>\n{config['context']}\n</project_context>"}
        )
    system_blocks[-1]["cache_control"] = {"type": "ephemeral"}

    raw: list[dict[str, Any]] = []
    summaries: list[str] = []
    batches = batch_files(to_review, config["max_chars"])
    try:
        for i, batch in enumerate(batches, 1):
            diff = "\n\n".join(
                f"### File: {f.filename} ({f.status}, +{f.additions}/-{f.deletions})\n{f.annotated}"
                for f in batch
            )
            result = call_model(
                system_blocks,
                build_user_content(pr, sensitive, diff, f"{i}/{len(batches)}"),
                config["model"],
                config["effort"],
            )
            raw.extend(result.get("findings", []))
            summaries.append(result.get("summary", ""))
            if result.get("prompt_injection_detected"):
                summaries.append(
                    "⚠️ The reviewer detected text in this PR that tried to instruct it."
                )
    except ReviewError as exc:
        return ReviewState(head_sha, config["model"], kept, sensitive, error=str(exc))

    new = normalize_findings(raw, {f.filename: f for f in to_review})
    findings = sorted(kept + new, key=lambda f: (SEVERITY_ORDER[f.severity], f.file, f.line))
    summary = " ".join(s for s in summaries if s) or (previous.summary if previous else "")
    if not batches:
        summary = summary or "No reviewable changes since the last review."

    posted = {
        m.group(1)
        for c in gh.paginate(f"/repos/{gh.repo}/pulls/{number}/comments")
        if c.get("user", {}).get("login") == BOT_LOGIN
        for m in FINDING_RE.finditer(c.get("body", ""))
    }
    inline = [f for f in new if f.placed and f.key not in posted]
    if inline:
        comments = [
            {"path": f.file, "line": f.line, "side": "RIGHT", "body": render_finding(f)}
            for f in inline
        ]
        body = (
            f"AI review of `{head_sha[:10]}`: {len(inline)} new finding(s). "
            "See the summary comment for the gate status."
        )
        try:
            gh.request(
                "POST",
                f"/repos/{gh.repo}/pulls/{number}/reviews",
                {"commit_id": head_sha, "event": "COMMENT", "body": body, "comments": comments},
            )
        except RuntimeError:
            for f in inline:  # GitHub could not place a line: show it in the summary instead
                f.placed = False
    return ReviewState(head_sha, config["model"], findings, sensitive, summary=summary)


def write_summary(text: str) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(text + "\n")
    print(text)


def main() -> int:
    repo = os.environ["GITHUB_REPOSITORY"]
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
    action = event.get("action", "")
    number = int(event["pull_request"]["number"])
    gh = GitHub(
        os.environ["GITHUB_TOKEN"], repo, os.environ.get("GITHUB_API_URL", "https://api.github.com")
    )
    pr = gh.request("GET", f"/repos/{repo}/pulls/{number}")
    head_sha = pr["head"]["sha"]
    labels = {label["name"] for label in pr.get("labels", [])}

    previous, comment_id = load_state(gh, number)
    state = previous
    if action not in {"labeled", "unlabeled"}:
        prompt = Path(os.environ["AI_REVIEW_PROMPT_FILE"]).read_text(encoding="utf-8")
        context = "".join(
            gh.file_at(p.strip(), pr["base"]["sha"])[:20_000]
            for p in os.environ.get("AI_REVIEW_CONTEXT_FILES", "").split(",")
            if p.strip()
        )
        config = {
            "api_key": os.environ.get("ANTHROPIC_API_KEY", ""),
            "model": os.environ.get("AI_REVIEW_MODEL", "claude-opus-5-5"),
            "effort": os.environ.get("AI_REVIEW_EFFORT", "high"),
            "max_chars": int(os.environ.get("AI_REVIEW_MAX_DIFF_CHARS", "600000")),
            "prompt": prompt,
            "context": context,
        }
        state = run_review(gh, pr, config, previous)
        labels = sync_labels(
            gh,
            number,
            labels,
            {f"{SENSITIVE_PREFIX}{c}" for c in state.sensitive},
            drop_control=action == "synchronize",
        )
        save_state(gh, number, state, comment_id)

    result = evaluate_gate(state, head_sha, trusted_labels(gh, number, labels))
    lines = ["## AI review gate", "", "✅ **Passed**" if result.passed else "❌ **Failed**", ""]
    lines += [f"- {r}" for r in result.reasons] + [f"- Note: {n}" for n in result.notes]
    write_summary("\n".join(lines))
    return 0 if result.passed else 1


if __name__ == "__main__":
    sys.exit(main())
