from __future__ import annotations

from pathlib import Path

from pydantic import ValidationError

from gameintel.domain import SourceManifest
from gameintel.pipelines.acquire_errors import AcquisitionError
from gameintel.pipelines.paths import (
    prepare_writable_file,
    require_writable_destination,
)


def publish_manifest(path: Path, manifest: SourceManifest, *, data_dir: Path) -> None:
    temporary = path.with_name(path.name + ".tmp")
    prepare_writable_file(temporary, data_dir)
    require_writable_destination(path, data_dir)
    try:
        temporary.write_text(manifest.model_dump_json(indent=2) + "\n")
        temporary.replace(path)
    except OSError as exc:
        if temporary.exists() or temporary.is_symlink():
            require_writable_destination(temporary, data_dir)
            temporary.unlink()
        raise AcquisitionError(f"manifest publication failed: {path}") from exc


def load_manifest(path: Path, *, data_dir: Path) -> SourceManifest | None:
    require_writable_destination(path, data_dir)
    if not path.is_file():
        return None
    try:
        return SourceManifest.model_validate_json(path.read_text())
    except (OSError, UnicodeDecodeError, ValidationError):
        return None
