from __future__ import annotations

from pathlib import Path

from pydantic import ValidationError

from gameintel.domain import SourceManifest
from gameintel.pipelines.acquire_errors import AcquisitionError


def publish_manifest(path: Path, manifest: SourceManifest) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    try:
        temporary.write_text(manifest.model_dump_json(indent=2) + "\n")
        temporary.replace(path)
    except OSError as exc:
        if temporary.exists():
            temporary.unlink()
        raise AcquisitionError(f"manifest publication failed: {path}") from exc


def load_manifest(path: Path) -> SourceManifest | None:
    if not path.is_file():
        return None
    try:
        return SourceManifest.model_validate_json(path.read_text())
    except (OSError, UnicodeDecodeError, ValidationError):
        return None
