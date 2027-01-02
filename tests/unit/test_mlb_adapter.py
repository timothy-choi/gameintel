from __future__ import annotations

import math
from datetime import UTC, datetime

import pytest

from gameintel.adapters.mlb import (
    MappingError,
    MissingColumnsError,
    map_play_row,
    raw_record_hash,
    validate_required_columns,
)
from gameintel.domain import BaseballEventExtension, canonical_event_key, stable_id

RECEIVED = datetime(2026, 12, 31, tzinfo=UTC)
SOURCE = "retrosheet"
PA_FLAGS = (
    "single",
    "double",
    "triple",
    "hr",
    "sh",
    "sf",
    "hbp",
    "walk",
    "k",
    "xi",
    "roe",
    "fc",
    "othout",
    "noout",
)
NON_PA_FLAGS = (
    "fle",
    "wp",
    "pb",
    "bk",
    "oa",
    "di",
    "sb2",
    "sb3",
    "sbh",
    "cs2",
    "cs3",
    "csh",
    "pko1",
    "pko2",
    "pko3",
)


def _csv_row(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "gid": "SYN20240401A0",
        "event": "S7",
        "inning": "1",
        "top_bot": "0",
        "vis_home": "0",
        "batteam": "AWY",
        "pitteam": "HME",
        "score_v": "0",
        "score_h": "0",
        "batter": "awy001",
        "pitcher": "hme001",
        "balls": "1",
        "strikes": "2",
        "count": "12",
        "pa": "1",
        "k_safe": "0",
        "outs_pre": "0",
        "outs_post": "0",
        "br1_pre": "",
        "br2_pre": "",
        "br3_pre": "",
        "br1_post": "awy001",
        "br2_post": "",
        "br3_post": "",
        "runs": "0",
        "pn": "1",
        "gametype": "regular",
    }
    for flag in (*PA_FLAGS, *NON_PA_FLAGS):
        row[flag] = "0"
    row["single"] = "1"
    row.update(overrides)
    return row


def _map(row: dict[str, object]) -> object:
    return map_play_row(row, source=SOURCE, received_at_utc=RECEIVED)


def test_validate_required_columns_rejects_missing_fields() -> None:
    with pytest.raises(MissingColumnsError) as exc_info:
        validate_required_columns(["gid", "pn"])
    assert "vis_home" in exc_info.value.missing
    assert "score_h" in exc_info.value.missing
    assert "gametype" not in exc_info.value.missing


def test_maps_single_and_keeps_null_clock() -> None:
    mapped = _map(_csv_row())
    assert not isinstance(mapped, MappingError)
    event = mapped
    assert event.source == SOURCE
    assert event.sport_id == "baseball"
    assert event.league_id == "mlb"
    assert event.external_game_id == "SYN20240401A0"
    assert event.external_event_id == "1"
    assert event.sequence == 1
    assert event.period == 1
    assert event.clock is None
    assert event.event_time_utc is None
    assert event.event_type == "single"
    assert event.actor_id == "awy001"
    assert event.team_id == "AWY"
    assert event.score_home_after == 0
    assert event.score_away_after == 0
    assert event.revision == 1
    assert event.extension is not None
    extension = BaseballEventExtension.model_validate(event.extension)
    assert extension.inning_half == "top"
    assert extension.batting_side == "visiting"
    assert extension.runs_scored == 0
    assert extension.balls == 1
    assert extension.strikes == 2
    assert extension.on_1b_pre is False
    assert extension.on_1b_post is True
    assert extension.runner_1b_post == "awy001"
    assert extension.event_raw == "S7"
    assert extension.pa is True


def test_bottom_inning_maps_home_batting_side() -> None:
    mapped = _map(
        _csv_row(
            top_bot="1",
            vis_home="1",
            batteam="HME",
            pitteam="AWY",
            batter="hme010",
            pitcher="awy010",
            event="HR/F8",
            single="0",
            hr="1",
            runs="1",
            br1_post="",
        )
    )
    assert not isinstance(mapped, MappingError)
    assert mapped.extension is not None
    assert mapped.extension["inning_half"] == "bottom"
    assert mapped.extension["batting_side"] == "home"
    assert mapped.score_home_after == 1
    assert mapped.score_away_after == 0
    assert mapped.event_type == "home_run"


def test_home_team_batting_in_top_half_uses_vis_home_for_scores() -> None:
    mapped = _map(
        _csv_row(
            gid="SYN20240405F0",
            top_bot="0",
            vis_home="1",
            batteam="III",
            pitteam="JJJ",
            batter="iii002",
            pitcher="jjj001",
            event="HR/F7",
            single="0",
            hr="1",
            runs="2",
            br1_pre="iii001",
            br1_post="",
            pn="2",
        )
    )
    assert not isinstance(mapped, MappingError)
    assert mapped.extension is not None
    assert mapped.extension["inning_half"] == "top"
    assert mapped.extension["batting_side"] == "home"
    assert mapped.score_home_after == 2
    assert mapped.score_away_after == 0
    assert mapped.team_id == "III"


def test_non_scoring_play_keeps_zero_runs() -> None:
    mapped = _map(_csv_row(runs="0", score_v="2", score_h="1"))
    assert not isinstance(mapped, MappingError)
    assert mapped.extension is not None
    assert mapped.extension["runs_scored"] == 0
    assert mapped.score_away_after == 2
    assert mapped.score_home_after == 1


def test_unknown_counts_and_blank_optional_fields_stay_null() -> None:
    mapped = _map(
        _csv_row(
            balls="",
            strikes="",
            count="??",
            batter="",
            pitcher="",
            br1_post="",
        )
    )
    assert not isinstance(mapped, MappingError)
    assert mapped.clock is None
    assert mapped.actor_id is None
    assert mapped.extension is not None
    assert mapped.extension["balls"] is None
    assert mapped.extension["strikes"] is None
    assert mapped.extension["count_raw"] == "??"
    assert mapped.extension["batter"] is None
    assert mapped.extension["on_1b_post"] is False


def test_known_count_raw_preserves_retrosheet_convention() -> None:
    mapped = _map(_csv_row(balls="1", strikes="2", count="12"))
    zero = _map(_csv_row(balls="0", strikes="0", count="00"))
    assert not isinstance(mapped, MappingError)
    assert not isinstance(zero, MappingError)
    assert mapped.extension is not None
    assert zero.extension is not None
    assert mapped.extension["count_raw"] == "12"
    assert zero.extension["count_raw"] == "00"
    assert mapped.extension["balls"] == 1
    assert mapped.extension["strikes"] == 2


def test_plate_appearance_keeps_batter_actor_when_runner_is_present() -> None:
    mapped = _map(
        _csv_row(
            batter="awy001",
            br1_pre="awy099",
            br1_post="awy001",
            br2_post="awy099",
            single="1",
        )
    )
    assert not isinstance(mapped, MappingError)
    assert mapped.event_type == "single"
    assert mapped.actor_id == "awy001"
    assert mapped.actor_id != "awy099"


def test_non_plate_appearance_stolen_base_maps_without_pa_outcome() -> None:
    mapped = _map(
        _csv_row(
            event="SB2",
            pa="0",
            single="0",
            sb2="1",
            batter="awy001",
            balls="",
            strikes="",
            count="??",
            br1_pre="awy099",
            br1_post="",
            br2_post="awy099",
            pn="2",
        )
    )
    assert not isinstance(mapped, MappingError)
    assert mapped.event_type == "stolen_base_2"
    assert mapped.actor_id == "awy099"
    assert mapped.actor_id != "awy001"
    assert mapped.extension is not None
    assert mapped.extension["pa"] is False
    assert mapped.extension["batter"] == "awy001"
    assert mapped.extension["on_1b_pre"] is True
    assert mapped.extension["on_2b_post"] is True


def test_stolen_base_without_origin_runner_does_not_use_batter() -> None:
    mapped = _map(
        _csv_row(
            event="SB2",
            pa="0",
            single="0",
            sb2="1",
            batter="awy001",
            br1_pre="",
            br1_post="",
            br2_post="",
        )
    )
    assert not isinstance(mapped, MappingError)
    assert mapped.event_type == "stolen_base_2"
    assert mapped.actor_id is None


def test_ambiguous_non_pa_event_does_not_assign_batter() -> None:
    wild_pitch = _map(
        _csv_row(
            event="WP",
            pa="0",
            single="0",
            wp="1",
            batter="awy001",
            br1_pre="awy099",
            br2_pre="awy098",
            br1_post="",
            br2_post="awy099",
            br3_post="awy098",
        )
    )
    compound = _map(
        _csv_row(
            event="WP.SB2",
            pa="0",
            single="0",
            wp="1",
            sb2="1",
            batter="awy001",
            br1_pre="awy099",
            br1_post="",
            br2_post="awy099",
        )
    )
    assert not isinstance(wild_pitch, MappingError)
    assert not isinstance(compound, MappingError)
    assert wild_pitch.event_type == "wild_pitch"
    assert compound.event_type == "compound_non_pa"
    assert wild_pitch.actor_id is None
    assert compound.actor_id is None


def test_compound_non_pa_event_type() -> None:
    mapped = _map(
        _csv_row(
            event="WP.SB2",
            pa="0",
            single="0",
            wp="1",
            sb2="1",
            br1_pre="awy099",
            br1_post="",
            br2_post="awy099",
        )
    )
    assert not isinstance(mapped, MappingError)
    assert mapped.event_type == "compound_non_pa"


def test_walk_off_and_extra_inning_periods() -> None:
    walk_off = _map(
        _csv_row(
            gid="SYN20240402B0",
            inning="9",
            top_bot="1",
            vis_home="1",
            batteam="HHH",
            pitteam="BBB",
            batter="hhh009",
            pitcher="bbb009",
            score_v="3",
            score_h="3",
            event="HR/F7",
            single="0",
            hr="1",
            runs="1",
            br1_post="",
            pn="2",
        )
    )
    extras = _map(
        _csv_row(
            gid="SYN20240403C0",
            inning="10",
            top_bot="0",
            vis_home="0",
            batteam="CCC",
            pitteam="DDD",
            batter="ccc003",
            pitcher="ddd003",
            score_v="3",
            score_h="3",
            event="HR/F9",
            single="0",
            hr="1",
            runs="1",
            br1_post="",
            pn="1",
        )
    )
    assert not isinstance(walk_off, MappingError)
    assert walk_off.period == 9
    assert walk_off.score_home_after == 4
    assert walk_off.score_away_after == 3
    assert not isinstance(extras, MappingError)
    assert extras.period == 10
    assert extras.score_away_after == 4
    assert extras.score_home_after == 3


def test_doubleheader_game_identities_remain_distinct() -> None:
    first = _map(_csv_row(gid="SYN20240704E1", pn="1"))
    second = _map(_csv_row(gid="SYN20240704E2", pn="1"))
    assert not isinstance(first, MappingError)
    assert not isinstance(second, MappingError)
    assert first.external_game_id == "SYN20240704E1"
    assert second.external_game_id == "SYN20240704E2"
    assert first.event_id != second.event_id


def test_missing_runs_does_not_invent_post_play_scores() -> None:
    mapped = _map(_csv_row(runs="", score_v="1", score_h="0"))
    assert not isinstance(mapped, MappingError)
    assert mapped.extension is not None
    assert mapped.extension["runs_scored"] is None
    assert mapped.score_home_after is None
    assert mapped.score_away_after is None


def test_identity_whitespace_is_normalized_before_ids() -> None:
    mapped = _map(_csv_row(gid=" SYN20240401A0 ", pn=" 1 "))
    assert not isinstance(mapped, MappingError)
    assert mapped.external_game_id == "SYN20240401A0"
    assert mapped.external_event_id == "1"
    expected_id = stable_id(SOURCE, "SYN20240401A0", "1", 1)
    assert mapped.event_id == expected_id
    assert canonical_event_key(
        mapped.source,
        mapped.external_game_id,
        mapped.external_event_id,
        mapped.revision,
    ) == (SOURCE, "SYN20240401A0", "1", 1)


def test_missing_identity_returns_structured_error() -> None:
    mapped = _map(_csv_row(gid=""))
    assert isinstance(mapped, MappingError)
    assert mapped.reason_code == "missing_identity"
    mapped_pn = _map(_csv_row(pn=""))
    assert isinstance(mapped_pn, MappingError)
    assert mapped_pn.reason_code == "missing_identity"


def test_non_integral_pn_returns_structured_error() -> None:
    mapped = _map(_csv_row(pn="1.5"))
    assert isinstance(mapped, MappingError)
    assert mapped.reason_code == "invalid_identity"


def test_invalid_numeric_values_return_structured_errors() -> None:
    balls = _map(_csv_row(balls="abc"))
    vis_home = _map(_csv_row(vis_home="2"))
    outs = _map(_csv_row(outs_pre="4"))
    assert isinstance(balls, MappingError)
    assert balls.reason_code == "invalid_numeric"
    assert isinstance(vis_home, MappingError)
    assert vis_home.reason_code == "invalid_record"
    assert isinstance(outs, MappingError)
    assert outs.reason_code == "invalid_record"


def test_non_string_identities_are_rejected() -> None:
    mapped = _map(_csv_row(gid=True, batteam=1))
    assert isinstance(mapped, MappingError)
    assert mapped.reason_code == "invalid_identity"


def test_hash_is_independent_of_column_order() -> None:
    row = _csv_row()
    reversed_row = dict(reversed(list(row.items())))
    assert raw_record_hash(row) == raw_record_hash(reversed_row)


def test_integral_numeric_representations_hash_identically() -> None:
    csv_hash = raw_record_hash(_csv_row(pn="1", inning="1", runs="0"))
    typed_hash = raw_record_hash(_csv_row(pn=1.0, inning=1, runs=0))
    assert csv_hash == typed_hash


def test_conflicting_payloads_produce_different_hashes() -> None:
    original = raw_record_hash(_csv_row())
    conflict = raw_record_hash(_csv_row(event="D8", single="0", double="1"))
    extra = raw_record_hash(_csv_row(loc="7"))
    assert original != conflict
    assert original != extra


def test_hash_does_not_collapse_nan_or_infinity_to_null() -> None:
    null_hash = raw_record_hash(_csv_row(runs=None))
    nan_hash = raw_record_hash(_csv_row(runs=math.nan))
    inf_hash = raw_record_hash(_csv_row(runs=math.inf))
    assert nan_hash != null_hash
    assert inf_hash != null_hash
    mapped = _map(_csv_row(runs=math.nan))
    assert isinstance(mapped, MappingError)
    assert mapped.reason_code == "invalid_numeric"


def test_unknown_extra_columns_do_not_break_mapping() -> None:
    mapped = _map(_csv_row(loc="7", hittype="G"))
    assert not isinstance(mapped, MappingError)
    assert mapped.extension is not None
    assert "loc" not in mapped.extension
    assert "hittype" not in mapped.extension


def test_supported_flag_representations_hash_identically() -> None:
    assert raw_record_hash(_csv_row(pa="1", single="1")) == raw_record_hash(
        _csv_row(pa=1, single=1)
    )
    assert raw_record_hash(_csv_row(pa=1.0, single=True)) == raw_record_hash(
        _csv_row(pa="1", single="1")
    )


def test_near_integral_numeric_string_pn_is_rejected() -> None:
    mapped = _map(_csv_row(pn="1.0000000000000001"))
    assert isinstance(mapped, MappingError)
    assert mapped.reason_code == "invalid_identity"


def test_large_integral_numeric_string_pn_keeps_exact_identity() -> None:
    mapped = _map(_csv_row(pn="9007199254740993.0"))
    assert not isinstance(mapped, MappingError)
    assert mapped.external_event_id == "9007199254740993"
