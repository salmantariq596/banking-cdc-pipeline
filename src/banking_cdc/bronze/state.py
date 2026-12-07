"""Guard on the pairing of the Bronze output folder and its streaming checkpoint."""

from __future__ import annotations

from pathlib import Path


def _has_entries(folder: Path) -> bool:
    return folder.is_dir() and any(folder.iterdir())


def require_paired_state(output: Path, checkpoint: Path) -> None:
    """Refuse to start when only one of the two folders survived a reset.

    With the checkpoint gone, batch ids restart at 0 and the file sink silently skips every id
    already listed in ``_spark_metadata``. With the output gone, the job resumes mid-stream and
    the earlier history is never written again.
    """
    written = _has_entries(output / "_spark_metadata")
    if written and not _has_entries(checkpoint / "offsets"):
        raise SystemExit(
            f"{output} has data but {checkpoint} has no checkpoint: new records would be "
            "silently skipped. Move both aside together, or restore the checkpoint."
        )
    if not written and _has_entries(checkpoint / "commits"):
        raise SystemExit(
            f"{checkpoint} has committed batches but {output} has no data: history would be "
            "missing. Move both aside together, or restore the output."
        )
