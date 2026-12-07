from pathlib import Path

import pytest

from banking_cdc.bronze.state import require_paired_state


def _touch(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("x", encoding="utf-8")


def test_fresh_start_is_allowed(tmp_path: Path) -> None:
    require_paired_state(tmp_path / "out", tmp_path / "cp")


def test_matching_output_and_checkpoint_resume(tmp_path: Path) -> None:
    _touch(tmp_path / "out" / "_spark_metadata" / "0")
    _touch(tmp_path / "cp" / "offsets" / "0")
    _touch(tmp_path / "cp" / "commits" / "0")
    require_paired_state(tmp_path / "out", tmp_path / "cp")


def test_crash_before_the_first_batch_was_written_can_resume(tmp_path: Path) -> None:
    _touch(tmp_path / "cp" / "offsets" / "0")
    require_paired_state(tmp_path / "out", tmp_path / "cp")


def test_missing_checkpoint_is_refused(tmp_path: Path) -> None:
    _touch(tmp_path / "out" / "_spark_metadata" / "0")
    with pytest.raises(SystemExit, match="silently skipped"):
        require_paired_state(tmp_path / "out", tmp_path / "cp")


def test_missing_output_is_refused(tmp_path: Path) -> None:
    _touch(tmp_path / "cp" / "offsets" / "0")
    _touch(tmp_path / "cp" / "commits" / "0")
    with pytest.raises(SystemExit, match="history would be"):
        require_paired_state(tmp_path / "out", tmp_path / "cp")
