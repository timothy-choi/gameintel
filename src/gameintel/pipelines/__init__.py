"""Pipelines for acquisition, processing, reconciliation, publication, and manifests."""

from gameintel.pipelines.acquire import (
    AcquisitionResult,
    acquire_nflverse_pbp,
    acquire_nflverse_schedules,
    register_local_pbp,
    register_local_schedules,
)
from gameintel.pipelines.acquire_errors import AcquisitionError
from gameintel.pipelines.ingest import (
    IngestionResult,
    PublishedSnapshot,
    ingest_nfl_snapshot,
    load_current_nfl_snapshot,
    load_current_source_manifest,
)
from gameintel.pipelines.ingest_errors import IngestionError
from gameintel.pipelines.process import (
    PlayDataset,
    ProcessingResult,
    load_play_dataset,
    process_nfl_plays,
)
from gameintel.pipelines.process_errors import ProcessingError
from gameintel.pipelines.reconcile import (
    ExpectedGameResult,
    GameReconciliation,
    ReconciliationResult,
    load_expected_results,
    reconcile_final_scores,
)

__all__ = [
    "AcquisitionError",
    "AcquisitionResult",
    "ExpectedGameResult",
    "GameReconciliation",
    "IngestionError",
    "IngestionResult",
    "PlayDataset",
    "ProcessingError",
    "ProcessingResult",
    "PublishedSnapshot",
    "ReconciliationResult",
    "acquire_nflverse_pbp",
    "acquire_nflverse_schedules",
    "ingest_nfl_snapshot",
    "load_current_nfl_snapshot",
    "load_current_source_manifest",
    "load_expected_results",
    "load_play_dataset",
    "process_nfl_plays",
    "reconcile_final_scores",
    "register_local_pbp",
    "register_local_schedules",
]
