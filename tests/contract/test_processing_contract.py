from __future__ import annotations

import csv
import json
from datetime import UTC, datetime
from pathlib import Path

from gameintel.domain import CanonicalEvent, QuarantineRecord
from gameintel.pipelines import process_nfl_plays, reconcile_final_scores

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)


def test_synthetic_fixture_processing_and_independent_reconciliation() -> None:
    with (FIXTURES / "nfl" / "sample_plays.csv").open(newline="") as handle:
        reader = csv.DictReader(handle)
        columns = list(reader.fieldnames or [])
        rows = list(reader)
    expected = json.loads((FIXTURES / "nfl" / "expected_results.json").read_text())
    processed = process_nfl_plays(
        rows,
        columns=columns,
        source="synthetic_nfl",
        ingestion_run_id="run-fixture",
        received_at_utc=RECEIVED,
    )
    for event in processed.accepted_events:
        CanonicalEvent.model_validate(event.model_dump())
    for record in processed.quarantine_records:
        QuarantineRecord.model_validate(record.model_dump())
    assert processed.input_row_count == 22
    assert processed.accepted_event_count == 18
    assert processed.identical_duplicate_count == 1
    assert processed.conflicting_duplicate_count == 1
    assert processed.deleted_event_count == 1
    assert processed.malformed_row_count == 1
    assert processed.quarantine_record_count == 3
    reconciliation = reconcile_final_scores(
        processed,
        expected["games"],
        coverage="full_season",
        season=2024,
    )
    assert reconciliation.status == "passed"
    assert reconciliation.matched_game_count == 2
