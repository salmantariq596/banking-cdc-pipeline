"""Deterministic parts of the AI review gate (.github/actions/ai-review/review.py)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest

_PATH = Path(__file__).resolve().parents[2] / ".github" / "actions" / "ai-review" / "review.py"


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("ai_review", _PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["ai_review"] = module
    spec.loader.exec_module(module)
    return module


rv = _load()

PATCH = """@@ -10,4 +10,5 @@ def transfer(a, b, amount):
     source = load(a)
-    if source.balance > amount:
+    if source.balance >= amount:
+        audit(a, b)
         debit(a, amount)
\\ No newline at end of file"""


def _finding(severity: str = "high", line: int = 11, file: str = "src/x.py", **kw: str):  # type: ignore[no-untyped-def]
    base = {
        "file": file,
        "line": line,
        "severity": severity,
        "category": "logic",
        "confidence": "high",
        "title": "Off by one",
        "problem": "p",
        "failure_scenario": "f",
        "suggested_fix": "s",
    }
    base.update(kw)
    return base


def _changed(name: str, patch: str = PATCH):  # type: ignore[no-untyped-def]
    f = rv.ChangedFile(name, "modified", patch, 2, 1)
    f.annotated, f.commentable = rv.annotate_patch(patch)
    return f


def test_annotate_patch_numbers_new_side_lines() -> None:
    annotated, commentable = rv.annotate_patch(PATCH)
    assert commentable == {10, 11, 12, 13}
    assert "+   11 |     if source.balance >= amount:" in annotated
    assert "-      |     if source.balance > amount:" in annotated
    assert "No newline" not in annotated


def test_sensitive_detection_by_content_and_path() -> None:
    files = [
        _changed("src/app/service.py", "@@ -1 +1 @@\n-x = 1\n+cur.execute('DELETE FROM accounts')"),
        _changed(
            "sql/source/030_procedures.sql",
            "@@ -1 +1 @@\n-a\n+UPDATE ACCOUNTS SET current_balance = 0",
        ),
        _changed(".github/workflows/ci.yml", "@@ -1 +1 @@\n-a\n+b"),
        _changed("README.md", "@@ -1 +1 @@\n-hello\n+world"),
    ]
    hits = rv.detect_sensitive(files)
    assert hits["data-deletion"] == ["src/app/service.py"]
    assert "sql/source/030_procedures.sql" in hits["money"]
    assert "sql/source/030_procedures.sql" in hits["migration"]
    assert hits["ci-cd"] == [".github/workflows/ci.yml"]
    assert all("README.md" not in v for v in hits.values())


def test_skip_patterns() -> None:
    assert rv.should_skip("frontend/package-lock.json")
    assert rv.should_skip("data/bronze/part-0.parquet")
    assert not rv.should_skip("src/banking_cdc/money.py")


def test_normalize_drops_low_confidence_and_unknown_files_and_marks_placement() -> None:
    files = {"src/x.py": _changed("src/x.py")}
    raw = [
        _finding(line=11),
        _finding(line=99, title="Elsewhere"),  # not on a diff line
        _finding(confidence="low", title="Guess"),  # discarded
        _finding(file="src/other.py", title="Ghost"),  # file not in review
        _finding(line=11),  # duplicate
    ]
    findings = rv.normalize_findings(raw, files)
    assert [(f.title, f.line, f.placed) for f in findings] == [
        ("Off by one", 11, True),
        ("Elsewhere", 99, False),
    ]


def _state(*findings, sensitive=None, head="abc", error=""):  # type: ignore[no-untyped-def]
    return rv.ReviewState(
        head, "claude-opus-5-5", [rv.Finding(**f) for f in findings], sensitive or {}, error=error
    )


def test_gate_fails_closed_without_review_for_this_commit() -> None:
    assert not rv.evaluate_gate(None, "abc", set()).passed
    assert not rv.evaluate_gate(_state(head="old"), "abc", set()).passed


def test_gate_blocks_on_critical_or_high_only() -> None:
    assert not rv.evaluate_gate(_state(_finding("critical")), "abc", set()).passed
    assert not rv.evaluate_gate(_state(_finding("high")), "abc", set()).passed
    assert rv.evaluate_gate(
        _state(_finding("medium"), _finding("low", title="t2")), "abc", set()
    ).passed


def test_gate_override_and_human_verification() -> None:
    blocking = _state(_finding("critical"))
    assert rv.evaluate_gate(blocking, "abc", {rv.LABEL_OVERRIDE}).passed

    sensitive = _state(sensitive={"money": ["sql/a.sql"]})
    result = rv.evaluate_gate(sensitive, "abc", set())
    assert not result.passed
    assert "human-verified" in result.reasons[0]
    assert rv.evaluate_gate(sensitive, "abc", {rv.LABEL_HUMAN}).passed
    # Override does not replace human verification of sensitive areas.
    assert not rv.evaluate_gate(sensitive, "abc", {rv.LABEL_OVERRIDE}).passed


def test_gate_fails_on_review_error_unless_overridden() -> None:
    errored = _state(error="model declined")
    assert not rv.evaluate_gate(errored, "abc", set()).passed
    assert rv.evaluate_gate(errored, "abc", {rv.LABEL_OVERRIDE}).passed


def test_state_round_trips_through_the_comment_and_hides_markup() -> None:
    state = _state(_finding("high", title="Uses --> in title"), sensitive={"auth": ["a.py"]})
    body = state.to_comment()
    assert body.startswith(rv.STATE_MARKER)
    restored = rv.ReviewState.from_comment(body)
    assert restored is not None
    assert restored.findings[0].title == "Uses --> in title"
    assert restored.sensitive == {"auth": ["a.py"]}
    assert rv.ReviewState.from_comment("no state here") is None


def test_batching_respects_limit_and_rejects_oversized_files() -> None:
    files = [_changed(f"f{i}.py") for i in range(5)]
    batches = rv.batch_files(files, max_chars=600)
    assert sum(len(b) for b in batches) == 5
    assert len(batches) > 1
    with pytest.raises(rv.ReviewError, match="split this PR"):
        rv.batch_files(files, max_chars=50)


def test_finding_rendering_carries_dedup_marker() -> None:
    finding = rv.Finding(**_finding("critical"))
    text = rv.render_finding(finding)
    assert f"<!-- ai-finding:{finding.key} -->" in text
    assert "blocks merge" in text
