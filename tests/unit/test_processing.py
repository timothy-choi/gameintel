from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from gameintel.adapters.nfl import REQUIRED_COLUMNS
from gameintel.domain import QuarantineRecord
from gameintel.pipelines import ProcessingError, load_play_dataset, process_nfl_plays

RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)
RUN_ID = "run-gi001d-test"


def _row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "game_id": "SYN_2024_01_AWY_HME",
        "play_id": "36",
        "home_team": "HME",
        "away_team": "AWY",
        "season": "2024",
        "week": "1",
        "season_type": "REG",
        "qtr": "1",
        "time": "14:52",
        "play_type": "run",
        "posteam": "HME",
        "defteam": "AWY",
        "down": "1",
        "ydstogo": "10",
        "yardline_100": "75",
        "yards_gained": "4",
        "desc": "HME rush",
        "order_sequence": "2",
        "play_deleted": "0",
        "total_home_score": "0",
        "total_away_score": "0",
        "home_score": "7",
        "away_score": "3",
    }
    row.update(overrides)
    return row


def _process(rows: list[dict[str, object]], columns: list[str] | None = None):
    return process_nfl_plays(
        rows,
        columns=columns if columns is not None else list(REQUIRED_COLUMNS),
        source="nflverse",
        ingestion_run_id=RUN_ID,
        received_at_utc=RECEIVED,
    )


def _assert_accounting(result: object) -> None:
    assert result.input_row_count == (
        result.accepted_event_count
        + result.identical_duplicate_count
        + result.conflicting_duplicate_count
        + result.deleted_event_count
        + result.malformed_row_count
    )
    assert result.quarantine_record_count == (
        result.conflicting_duplicate_count
        + result.deleted_event_count
        + result.malformed_row_count
    )
    assert result.quarantine_record_count == len(result.quarantine_records)
    assert result.accepted_event_count == len(result.accepted_events)


def test_valid_rows_are_accepted() -> None:
    result = _process(
        [
            _row(play_id="1", order_sequence="1", play_type="kickoff"),
            _row(play_id="36", order_sequence="2"),
        ]
    )
    assert result.accepted_event_count == 2
    assert result.observed_game_ids == ("SYN_2024_01_AWY_HME",)
    assert result.games_with_accepted_events == ("SYN_2024_01_AWY_HME",)
    _assert_accounting(result)


def test_identical_duplicates_keep_first_event_and_are_counted() -> None:
    first = _row()
    duplicate = _row()
    result = _process([first, duplicate])
    assert result.accepted_event_count == 1
    assert result.identical_duplicate_count == 1
    assert result.quarantine_record_count == 0
    assert result.accepted_events[0].raw_record_hash
    _assert_accounting(result)


def test_conflicting_duplicates_quarantine_later_row() -> None:
    result = _process(
        [_row(), _row(play_type="pass", desc="conflict", yards_gained="9")]
    )
    assert result.accepted_event_count == 1
    assert result.conflicting_duplicate_count == 1
    assert result.accepted_events[0].event_type == "run"
    assert result.quarantine_records[0].reason_code == "conflicting_duplicate"
    _assert_accounting(result)


def test_deleted_rows_are_excluded_and_quarantined() -> None:
    result = _process([_row(play_id="270", play_deleted="1", desc="deleted kneel")])
    assert result.accepted_event_count == 0
    assert result.deleted_event_count == 1
    assert result.observed_game_ids == ("SYN_2024_01_AWY_HME",)
    assert result.games_with_accepted_events == ()
    assert result.quarantine_records[0].reason_code == "deleted_event"
    _assert_accounting(result)


def test_malformed_identities_do_not_drop_later_valid_rows() -> None:
    result = _process([_row(play_id=""), _row(play_id="36")])
    assert result.malformed_row_count == 1
    assert result.accepted_event_count == 1
    assert result.quarantine_records[0].reason_code == "missing_identity"
    _assert_accounting(result)


def test_deleted_row_does_not_reserve_identity() -> None:
    result = _process(
        [
            _row(play_id="36", play_deleted="1", desc="deleted first"),
            _row(play_id="36", play_deleted="0", desc="accepted later"),
        ]
    )
    assert result.deleted_event_count == 1
    assert result.accepted_event_count == 1
    assert result.accepted_events[0].extension is not None
    assert result.accepted_events[0].extension["play_deleted"] is False
    _assert_accounting(result)


def test_later_deleted_row_does_not_replace_accepted_event() -> None:
    result = _process(
        [
            _row(play_id="36", play_deleted="0"),
            _row(play_id="36", play_deleted="1", desc="deleted later"),
        ]
    )
    assert result.accepted_event_count == 1
    assert result.deleted_event_count == 1
    assert result.conflicting_duplicate_count == 0
    assert result.quarantine_records[0].reason_code == "deleted_event"
    _assert_accounting(result)


def test_malformed_row_precedes_duplicate_classification() -> None:
    result = _process([_row(), _row(play_id="36", qtr="not-a-number")])
    assert result.accepted_event_count == 1
    assert result.malformed_row_count == 1
    assert result.conflicting_duplicate_count == 0
    _assert_accounting(result)


def test_missing_required_columns_fail_the_dataset() -> None:
    row = _row()
    del row["play_id"]
    with pytest.raises(ProcessingError, match="play_id"):
        process_nfl_plays(
            [row],
            columns=[column for column in REQUIRED_COLUMNS if column != "play_id"],
            source="nflverse",
            ingestion_run_id=RUN_ID,
            received_at_utc=RECEIVED,
        )


def test_schema_validation_does_not_depend_on_the_first_row() -> None:
    incomplete = _row()
    del incomplete["qtr"]
    complete = _row(play_id="58", order_sequence="3")
    with pytest.raises(ProcessingError, match="qtr"):
        process_nfl_plays(
            [incomplete, complete],
            columns=[column for column in REQUIRED_COLUMNS if column != "qtr"],
            source="nflverse",
            ingestion_run_id=RUN_ID,
            received_at_utc=RECEIVED,
        )


def test_empty_dataset_with_valid_schema_is_processed_without_rows() -> None:
    result = process_nfl_plays(
        [],
        columns=list(REQUIRED_COLUMNS),
        source="nflverse",
        ingestion_run_id=RUN_ID,
        received_at_utc=RECEIVED,
    )
    assert result.input_row_count == 0
    assert result.accepted_event_count == 0
    assert result.observed_game_ids == ()
    _assert_accounting(result)


def test_empty_dataset_without_schema_fails() -> None:
    with pytest.raises(ProcessingError, match="schema"):
        process_nfl_plays(
            [],
            source="nflverse",
            ingestion_run_id=RUN_ID,
            received_at_utc=RECEIVED,
        )


def test_malformed_row_inside_valid_dataset_is_quarantined() -> None:
    result = _process([_row(), _row(play_id="99", down="9")])
    assert result.accepted_event_count == 1
    assert result.malformed_row_count == 1
    _assert_accounting(result)


def test_quarantine_records_serialize_with_bounded_safe_fields() -> None:
    huge = "x" * 500
    result = _process(
        [
            _row(
                game_id=math.nan,
                play_id=True,
                desc=huge,
                qtr=huge,
            )
        ]
    )
    record = result.quarantine_records[0]
    payload = json.loads(record.model_dump_json())
    QuarantineRecord.model_validate(payload)
    assert set(record.raw_payload_excerpt) <= {"game_id", "play_id", "order_sequence"}
    assert huge not in record.reason_detail
    assert len(record.reason_detail) <= 256
    excerpt_text = json.dumps(record.raw_payload_excerpt)
    assert huge not in excerpt_text
    assert "NaN" not in excerpt_text
    assert record.external_game_id is None
    assert record.external_event_id is None


def test_repeated_processing_is_deterministic() -> None:
    rows = [
        _row(play_id="1", order_sequence="1"),
        _row(play_id="1", order_sequence="1"),
        _row(play_id="36", play_type="pass", desc="conflict"),
        _row(play_id="270", play_deleted="1"),
        _row(play_id=""),
    ]
    first = _process(rows)
    second = _process(rows)
    assert [event.event_id for event in first.accepted_events] == [
        event.event_id for event in second.accepted_events
    ]
    assert [record.reason_code for record in first.quarantine_records] == [
        record.reason_code for record in second.quarantine_records
    ]
    assert first.accepted_event_count == second.accepted_event_count
    assert first.identical_duplicate_count == second.identical_duplicate_count
    assert first.conflicting_duplicate_count == second.conflicting_duplicate_count
    assert first.deleted_event_count == second.deleted_event_count
    assert first.malformed_row_count == second.malformed_row_count
    _assert_accounting(first)


def test_long_game_identities_are_observed_without_truncation() -> None:
    game_id = "G" * 200
    result = _process([_row(game_id=game_id)])
    assert result.accepted_event_count == 1
    assert result.observed_game_ids == (game_id,)
    assert result.games_with_accepted_events == (game_id,)
    excerpt = result.accepted_events[0].external_game_id
    assert excerpt == game_id


def test_invalid_ingestion_run_id_fails_before_processing_rows() -> None:
    with pytest.raises(ProcessingError, match="ingestion_run_id"):
        process_nfl_plays(
            [_row()],
            columns=list(REQUIRED_COLUMNS),
            source="nflverse",
            ingestion_run_id="   ",
            received_at_utc=RECEIVED,
        )
    with pytest.raises(ProcessingError, match="ingestion_run_id"):
        process_nfl_plays(
            [],
            columns=list(REQUIRED_COLUMNS),
            source="nflverse",
            ingestion_run_id="",
            received_at_utc=RECEIVED,
        )


def test_load_play_dataset_preserves_schema_and_rows(tmp_path: Path) -> None:
    path = tmp_path / "plays.parquet"
    pl.DataFrame([_row(), _row(play_id="58", order_sequence="3")]).write_parquet(path)
    dataset = load_play_dataset(path)
    assert "game_id" in dataset.columns
    assert len(dataset.rows) == 2
    result = process_nfl_plays(
        dataset.rows,
        columns=dataset.columns,
        source="nflverse",
        ingestion_run_id=RUN_ID,
        received_at_utc=RECEIVED,
    )
    assert result.accepted_event_count == 2
    _assert_accounting(result)
