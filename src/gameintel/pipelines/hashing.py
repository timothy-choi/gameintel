from __future__ import annotations

import hashlib
from pathlib import Path

from gameintel.pipelines.paths import prepare_writable_file

CHUNK_SIZE = 1024 * 1024


def sha256_file(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    byte_size = 0
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(CHUNK_SIZE)
            if not chunk:
                break
            digest.update(chunk)
            byte_size += len(chunk)
    return digest.hexdigest(), byte_size


def copy_and_hash(
    source: Path, destination: Path, *, data_dir: Path
) -> tuple[str, int]:
    prepare_writable_file(destination, data_dir)
    digest = hashlib.sha256()
    byte_size = 0
    with source.open("rb") as incoming, destination.open("wb") as outgoing:
        while True:
            chunk = incoming.read(CHUNK_SIZE)
            if not chunk:
                break
            digest.update(chunk)
            outgoing.write(chunk)
            byte_size += len(chunk)
    return digest.hexdigest(), byte_size
