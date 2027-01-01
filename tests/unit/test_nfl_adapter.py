from __future__ import annotations

import math
from datetime import UTC, datetime

import pytest

from gameintel.adapters.nfl import (
    MappingError,
    MissingColumnsError,
    map_play_row,
    raw_record_hash,
    validate_required_columns,
)
from gameintel.domain import canonical_event_key, stable_id

RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)
SOURCE = "nflverse"


def _csv_row(**overrides: object) -> dict[str, object]:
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


def _parquet_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "game_id": "SYN_2024_01_AWY_HME",
        "play_id": 36.0,
        "home_team": "HME",
        "away_team": "AWY",
        "season": 2024,
        "week": 1,
        "season_type": "REG",
        "qtr": 1.0,
        "time": "14:52",
        "play_type": "run",
        "posteam": "HME",
        "defteam": "AWY",
        "down": 1.0,
        "ydstogo": 10.0,
        "yardline_100": 75.0,
        "yards_gained": 4.0,
        "desc": "HME rush",
        "order_sequence": 2.0,
        "play_deleted": 0.0,
        "total_home_score": 0.0,
        "total_away_score": 0.0,
        "home_score": 7,
        "away_score": 3,
    }
    row.update(overrides)
    return row


def _map(row: dict[str, object]) -> object:
    return map_play_row(row, source=SOURCE, received_at_utc=RECEIVED)


def test_validate_required_columns_rejects_missing_fields() -> None:
    with pytest.raises(MissingColumnsError) as exc_info:
        validate_required_columns(["game_id", "play_id"])
    assert "total_home_score" in exc_info.value.missing
    assert "order_sequence" not in exc_info.value.missing


def test_maps_run_play_and_ignores_game_final_scores() -> None:
    mapped = _map(_csv_row())
    assert not isinstance(mapped, MappingError)
    event = mapped
    assert event.external_game_id == "SYN_2024_01_AWY_HME"
    assert event.external_event_id == "36"
    assert event.sequence == 2
    assert event.period == 1
    assert event.clock == "14:52"
    assert event.event_type == "run"
    assert event.team_id == "HME"
    assert event.score_home_after == 0
    assert event.score_away_after == 0
    assert event.sport_id == "american_football"
    assert event.league_id == "nfl"
    assert event.revision == 1
    assert event.event_time_utc is None
    assert event.extension is not None
    assert event.extension["yards_gained"] == 4
    assert event.extension["play_deleted"] is False


def test_unknown_possession_keeps_valid_running_scores() -> None:
    mapped = _map(
        _csv_row(
            play_id="210",
            play_type="no_play",
            posteam="",
            defteam="",
            down="",
            ydstogo="0",
            yardline_100="",
            yards_gained="",
            time="",
            desc="timeout",
            total_home_score="7",
            total_away_score="3",
        )
    )
    assert not isinstance(mapped, MappingError)
    assert mapped.team_id is None
    assert mapped.clock is None
    assert mapped.score_home_after == 7
    assert mapped.score_away_after == 3
    assert mapped.extension is not None
    assert mapped.extension["down"] is None
    assert mapped.extension["ydstogo"] is None
    assert mapped.extension["yards_gained"] is None


def test_period_marker_and_kickoff_keep_running_scores() -> None:
    marker = _map(
        _csv_row(
            play_id="250",
            play_type="",
            posteam="",
            defteam="",
            down="",
            ydstogo="0",
            yardline_100="",
            yards_gained="",
            time="00:00",
            desc="END QUARTER 4",
            total_home_score="7",
            total_away_score="3",
        )
    )
    kickoff = _map(
        _csv_row(
            play_id="1",
            play_type="kickoff",
            posteam="AWY",
            defteam="HME",
            down="",
            ydstogo="0",
            yards_gained="0",
            desc="AWY kicks off",
            order_sequence="1",
            total_home_score="0",
            total_away_score="0",
        )
    )
    assert not isinstance(marker, MappingError)
    assert marker.event_type == "period_marker"
    assert marker.score_home_after == 7
    assert marker.score_away_after == 3
    assert not isinstance(kickoff, MappingError)
    assert kickoff.event_type == "kickoff"
    assert kickoff.extension is not None
    assert kickoff.extension["yards_gained"] == 0
    assert kickoff.score_home_after == 0


def test_deleted_play_is_mapped_not_dropped() -> None:
    mapped = _map(_csv_row(play_id="270", play_deleted="1", desc="deleted kneel"))
    assert not isinstance(mapped, MappingError)
    assert mapped.extension is not None
    assert mapped.extension["play_deleted"] is True


def test_sequence_prefers_valid_order_sequence() -> None:
    mapped = _map(_csv_row(play_id="36", order_sequence="9"))
    assert not isinstance(mapped, MappingError)
    assert mapped.sequence == 9


def test_sequence_falls_back_when_order_sequence_missing_or_null() -> None:
    missing = _csv_row()
    del missing["order_sequence"]
    mapped_missing = _map(missing)
    mapped_null = _map(_csv_row(order_sequence=None))
    mapped_blank = _map(_csv_row(order_sequence=""))
    assert not isinstance(mapped_missing, MappingError)
    assert not isinstance(mapped_null, MappingError)
    assert not isinstance(mapped_blank, MappingError)
    assert mapped_missing.sequence == 36
    assert mapped_null.sequence == 36
    assert mapped_blank.sequence == 36


def test_invalid_order_sequence_returns_structured_error() -> None:
    mapped = _map(_csv_row(order_sequence="2.5"))
    assert isinstance(mapped, MappingError)
    assert mapped.reason_code == "invalid_sequence"
    mapped_text = _map(_csv_row(order_sequence="abc"))
    assert isinstance(mapped_text, MappingError)
    assert mapped_text.reason_code == "invalid_sequence"


def test_identity_whitespace_is_normalized_before_ids() -> None:
    mapped = _map(_csv_row(game_id=" SYN_2024_01_AWY_HME ", play_id=" 36 "))
    assert not isinstance(mapped, MappingError)
    assert mapped.external_game_id == "SYN_2024_01_AWY_HME"
    assert mapped.external_event_id == "36"
    expected_id = stable_id(SOURCE, "SYN_2024_01_AWY_HME", "36", 1)
    assert mapped.event_id == expected_id
    assert canonical_event_key(
        mapped.source,
        mapped.external_game_id,
        mapped.external_event_id,
        mapped.revision,
    ) == (SOURCE, "SYN_2024_01_AWY_HME", "36", 1)


def test_missing_identity_returns_structured_error() -> None:
    mapped = _map(_csv_row(play_id=""))
    assert isinstance(mapped, MappingError)
    assert mapped.reason_code == "missing_identity"


def test_csv_and_parquet_representations_hash_identically() -> None:
    csv_hash = raw_record_hash(_csv_row())
    parquet_hash = raw_record_hash(_parquet_row())
    assert csv_hash == parquet_hash
    mapped_csv = _map(_csv_row())
    mapped_parquet = _map(_parquet_row())
    assert not isinstance(mapped_csv, MappingError)
    assert not isinstance(mapped_parquet, MappingError)
    assert mapped_csv.raw_record_hash == mapped_parquet.raw_record_hash
    assert mapped_csv.event_id == mapped_parquet.event_id


def test_hash_is_independent_of_column_order() -> None:
    row = _csv_row()
    reversed_row = dict(reversed(list(row.items())))
    assert raw_record_hash(row) == raw_record_hash(reversed_row)


def test_conflicting_payloads_produce_different_hashes() -> None:
    original = raw_record_hash(_csv_row())
    conflict = raw_record_hash(_csv_row(play_type="pass", yards_gained="9"))
    extra = raw_record_hash(_csv_row(epa="0.4"))
    assert original != conflict
    assert original != extra


def test_hash_does_not_collapse_nan_or_infinity_to_null() -> None:
    null_hash = raw_record_hash(_parquet_row(yards_gained=None))
    nan_hash = raw_record_hash(_parquet_row(yards_gained=math.nan))
    inf_hash = raw_record_hash(_parquet_row(yards_gained=math.inf))
    assert nan_hash != null_hash
    assert inf_hash != null_hash
    assert nan_hash != inf_hash
    mapped = _map(_parquet_row(yards_gained=math.nan))
    assert isinstance(mapped, MappingError)
    assert mapped.reason_code == "invalid_numeric"


def test_unknown_extra_columns_do_not_break_mapping() -> None:
    mapped = _map(_csv_row(epa="0.4", wp="0.51"))
    assert not isinstance(mapped, MappingError)
    assert mapped.extension is not None
    assert "epa" not in mapped.extension


def test_non_integral_play_id_returns_structured_error() -> None:
    mapped = _map(_parquet_row(play_id=36.5))
    assert isinstance(mapped, MappingError)
    assert mapped.reason_code == "invalid_identity"


def test_near_integral_numeric_string_play_id_is_rejected() -> None:
    mapped = _map(_csv_row(play_id="36.0000000000000001"))
    assert isinstance(mapped, MappingError)
    assert mapped.reason_code == "invalid_identity"


def test_large_integral_numeric_string_play_id_keeps_exact_identity() -> None:
    mapped = _map(_csv_row(play_id="9007199254740993.0"))
    assert not isinstance(mapped, MappingError)
    assert mapped.external_event_id == "9007199254740993"


def test_valid_integral_play_id_strings_and_floats_still_map() -> None:
    from_string = _map(_csv_row(play_id="36.0"))
    from_float = _map(_parquet_row(play_id=36.0))
    assert not isinstance(from_string, MappingError)
    assert not isinstance(from_float, MappingError)
    assert from_string.external_event_id == "36"
    assert from_float.external_event_id == "36"


def test_malformed_game_id_values_return_structured_errors() -> None:
    nan_mapped = _map(_csv_row(game_id=math.nan))
    bool_mapped = _map(_csv_row(game_id=True))
    assert isinstance(nan_mapped, MappingError)
    assert isinstance(bool_mapped, MappingError)
    assert nan_mapped.reason_code == "invalid_identity"
    assert bool_mapped.reason_code == "invalid_identity"


def test_non_string_team_identities_are_rejected() -> None:
    mapped = _map(_csv_row(posteam=True, defteam=1))
    assert isinstance(mapped, MappingError)
    assert mapped.reason_code == "invalid_identity"


def test_hash_does_not_collapse_distinct_high_precision_numbers() -> None:
    exact = raw_record_hash(_csv_row(play_id="9007199254740993.0"))
    nearby = raw_record_hash(_csv_row(play_id="9007199254740992.0"))
    rounded = raw_record_hash(_csv_row(play_id="36"))
    near_integral = raw_record_hash(_csv_row(play_id="36.0000000000000001"))
    assert exact != nearby
    assert rounded != near_integral


def test_unknown_numeric_fields_preserve_type_distinctions() -> None:
    as_int = raw_record_hash(_csv_row(epa=1))
    as_float = raw_record_hash(_csv_row(epa=1.0))
    as_string = raw_record_hash(_csv_row(epa="1"))
    as_decimal_string = raw_record_hash(_csv_row(epa="1.0"))
    assert len({as_int, as_float, as_string, as_decimal_string}) == 4


def test_supported_play_deleted_flags_hash_identically() -> None:
    assert raw_record_hash(_csv_row(play_deleted=False)) == raw_record_hash(
        _csv_row(play_deleted=0)
    )
    assert raw_record_hash(_parquet_row(play_deleted=False)) == raw_record_hash(
        _parquet_row(play_deleted=0.0)
    )
    assert raw_record_hash(_csv_row(play_deleted="0")) == raw_record_hash(
        _csv_row(play_deleted=False)
    )
