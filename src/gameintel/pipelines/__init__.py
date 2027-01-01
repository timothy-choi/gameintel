"""Data acquisition and source manifests. Ingest orchestration remains deferred."""

from gameintel.pipelines.acquire import (
    AcquisitionResult,
    acquire_nflverse_pbp,
    acquire_nflverse_schedules,
    register_local_pbp,
    register_local_schedules,
)
from gameintel.pipelines.acquire_errors import AcquisitionError

__all__ = [
    "AcquisitionError",
    "AcquisitionResult",
    "acquire_nflverse_pbp",
    "acquire_nflverse_schedules",
    "register_local_pbp",
    "register_local_schedules",
]
