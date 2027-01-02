from __future__ import annotations

import argparse
import contextlib
import json
import sys
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Never, TextIO

from gameintel.pipelines import (
    AcquisitionError,
    AcquisitionResult,
    IngestionError,
    ProcessingError,
    acquire_nflverse_pbp,
    acquire_nflverse_schedules,
    ingest_nfl_snapshot,
    load_current_nfl_snapshot,
    load_current_source_manifest,
    register_local_pbp,
    register_local_schedules,
)
from gameintel.pipelines.paths import resolve_data_dir

SUPPORTED_SOURCE = "nflverse"
SUPPORTED_SPORT = "american_football"
SUPPORTED_LEAGUE = "nfl"


class CliError(Exception):
    """Raised for validated CLI usage failures after argument parsing."""


def main(
    argv: Sequence[str] | None = None,
    *,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    out = stdout or sys.stdout
    err = stderr or sys.stderr
    raw_argv = list(argv) if argv is not None else sys.argv[1:]
    json_requested = "--json" in raw_argv
    parser = _build_parser(json_output=json_requested, error_stream=err)
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            args = parser.parse_args(raw_argv)
    except SystemExit as exc:
        code = exc.code
        return 0 if code is None else int(code)

    json_output = bool(getattr(args, "json", False))
    try:
        _validate_args(args)
        payload = _dispatch(args)
    except CliError as exc:
        _write_error(err, str(exc), json_output=json_output)
        return 2
    except (AcquisitionError, IngestionError, ProcessingError, OSError) as exc:
        _write_error(err, str(exc), json_output=json_output)
        return 1

    _write_success(out, payload, json_output=json_output)
    return 0


class _CliArgumentParser(argparse.ArgumentParser):
    def __init__(
        self,
        *args: Any,
        json_output: bool = False,
        error_stream: TextIO | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.json_output = json_output
        self.error_stream = error_stream or sys.stderr

    def error(self, message: str) -> Never:
        if self.json_output:
            _write_error(self.error_stream, message, json_output=True)
            raise SystemExit(2)
        super().error(message)


def _build_parser(
    *, json_output: bool = False, error_stream: TextIO | None = None
) -> argparse.ArgumentParser:
    parser = _CliArgumentParser(
        prog="gameintel",
        description=(
            "GameIntel CLI for nflverse acquisition, ingestion, "
            "inspection, and verification."
        ),
        json_output=json_output,
        error_stream=error_stream,
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Data directory. Defaults to GAMEINTEL_DATA_DIR or ./data.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Write machine-readable JSON to stdout.",
    )
    subparsers = parser.add_subparsers(
        dest="command",
        required=True,
        parser_class=_CliArgumentParser,
    )

    download = _configure_subparser(
        subparsers.add_parser(
            "download",
            help="Download nflverse play-by-play or schedules.",
        ),
        json_output=json_output,
        error_stream=error_stream,
    )
    _add_source_dataset(download)
    download.add_argument("--season", type=int, help="Required for pbp.")
    download.add_argument(
        "--refresh",
        action="store_true",
        help="Re-download even if a verified snapshot already exists.",
    )
    download.add_argument("--expected-sha256", help="Optional expected SHA-256.")

    register = _configure_subparser(
        subparsers.add_parser(
            "register",
            help="Register an existing local Parquet source file.",
        ),
        json_output=json_output,
        error_stream=error_stream,
    )
    _add_source_dataset(register)
    register.add_argument("--season", type=int, help="Required for pbp.")
    register.add_argument(
        "--path",
        type=Path,
        required=True,
        help="Local Parquet file to register.",
    )
    register.add_argument("--expected-sha256", help="Optional expected SHA-256.")

    ingest = _configure_subparser(
        subparsers.add_parser(
            "ingest",
            help="Ingest verified source snapshots for one season.",
        ),
        json_output=json_output,
        error_stream=error_stream,
    )
    _add_sport_league_season(ingest)
    ingest.add_argument("--source", default=SUPPORTED_SOURCE)
    ingest.add_argument(
        "--fixture",
        type=Path,
        help="Optional local Parquet play-by-play file to register before ingest.",
    )

    inspect = _configure_subparser(
        subparsers.add_parser(
            "inspect",
            help="Inspect the current published snapshot.",
        ),
        json_output=json_output,
        error_stream=error_stream,
    )
    _add_sport_league_season(inspect)

    verify = _configure_subparser(
        subparsers.add_parser(
            "verify",
            help="Verify the current published snapshot integrity.",
        ),
        json_output=json_output,
        error_stream=error_stream,
    )
    _add_sport_league_season(verify)
    return parser


def _configure_subparser(
    parser: argparse.ArgumentParser,
    *,
    json_output: bool,
    error_stream: TextIO | None,
) -> argparse.ArgumentParser:
    if isinstance(parser, _CliArgumentParser):
        parser.json_output = json_output
        parser.error_stream = error_stream or sys.stderr
    return parser


def _add_source_dataset(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--source", required=True)
    parser.add_argument("--dataset", required=True, choices=("pbp", "schedules"))


def _add_sport_league_season(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--sport", required=True)
    parser.add_argument("--league", required=True)
    parser.add_argument("--season", required=True, type=int)


def _validate_args(args: argparse.Namespace) -> None:
    if args.command in {"download", "register"}:
        if args.source != SUPPORTED_SOURCE:
            raise CliError("source must be nflverse")
        if args.dataset == "pbp" and args.season is None:
            raise CliError("season is required for pbp")
        if args.dataset == "pbp" and args.season < 1:
            raise CliError("season must be a positive integer")
        if args.dataset == "schedules" and args.season is not None:
            raise CliError("season is not used for schedules")
        if args.command == "register" and args.path.suffix != ".parquet":
            raise CliError("local registration supports Parquet files only")
    if args.command in {"ingest", "inspect", "verify"}:
        if args.sport != SUPPORTED_SPORT:
            raise CliError("sport must be american_football")
        if args.league != SUPPORTED_LEAGUE:
            raise CliError("league must be nfl")
        if args.season < 1:
            raise CliError("season must be a positive integer")
    if args.command == "ingest":
        if args.source != SUPPORTED_SOURCE:
            raise CliError("source must be nflverse")
        if args.fixture is not None and args.fixture.suffix != ".parquet":
            raise CliError("fixture registration supports Parquet files only")


def _dispatch(args: argparse.Namespace) -> dict[str, Any]:
    data_dir = resolve_data_dir(args.data_dir)
    if args.command == "download":
        return _download(args, data_dir)
    if args.command == "register":
        return _register(args, data_dir)
    if args.command == "ingest":
        return _ingest(args, data_dir)
    if args.command == "inspect":
        return _inspect(args, data_dir)
    if args.command == "verify":
        return _verify(args, data_dir)
    raise CliError(f"unsupported command: {args.command}")


def _download(args: argparse.Namespace, data_dir: Path) -> dict[str, Any]:
    if args.dataset == "pbp":
        result = acquire_nflverse_pbp(
            season=args.season,
            data_dir=data_dir,
            expected_sha256=args.expected_sha256,
            refresh=args.refresh,
        )
    else:
        result = acquire_nflverse_schedules(
            data_dir=data_dir,
            expected_sha256=args.expected_sha256,
            refresh=args.refresh,
        )
    return _acquisition_payload(result, dataset=args.dataset, season=args.season)


def _register(args: argparse.Namespace, data_dir: Path) -> dict[str, Any]:
    if args.dataset == "pbp":
        result = register_local_pbp(
            args.path,
            season=args.season,
            data_dir=data_dir,
            expected_sha256=args.expected_sha256,
        )
    else:
        result = register_local_schedules(
            args.path,
            data_dir=data_dir,
            expected_sha256=args.expected_sha256,
        )
    return _acquisition_payload(result, dataset=args.dataset, season=args.season)


def _ingest(args: argparse.Namespace, data_dir: Path) -> dict[str, Any]:
    if args.fixture is not None:
        register_local_pbp(args.fixture, season=args.season, data_dir=data_dir)
    pbp_manifest = load_current_source_manifest(
        data_dir=data_dir,
        source=args.source,
        dataset="pbp",
        season=args.season,
    )
    expected_manifest = load_current_source_manifest(
        data_dir=data_dir,
        source=args.source,
        dataset="schedules",
        season=None,
    )
    result = ingest_nfl_snapshot(
        pbp_manifest=pbp_manifest,
        expected_manifest=expected_manifest,
        data_dir=data_dir,
        season=args.season,
        ingestion_run_id=_run_id(),
        received_at_utc=datetime.now(UTC),
    )
    return {
        "ok": True,
        "command": "ingest",
        "ingestion_id": result.ingestion_id,
        "ingestion_run_id": result.ingestion_run_id,
        "season": result.season,
        "accepted_event_count": result.accepted_event_count,
        "quarantine_record_count": result.quarantine_record_count,
        "reconciliation_status": result.reconciliation_status,
        "reused_snapshot": result.reused_snapshot,
        "snapshot_path": str(result.snapshot_path),
        "current_pointer_path": str(result.current_pointer_path),
        "summary": (
            f"ingest {result.reconciliation_status}: "
            f"accepted={result.accepted_event_count} "
            f"quarantine={result.quarantine_record_count} "
            f"id={result.ingestion_id} "
            f"reused={result.reused_snapshot} "
            f"path={result.snapshot_path}"
        ),
    }


def _inspect(args: argparse.Namespace, data_dir: Path) -> dict[str, Any]:
    snapshot = load_current_nfl_snapshot(data_dir=data_dir, season=args.season)
    return {
        "ok": True,
        "command": "inspect",
        "ingestion_id": snapshot.ingestion_id,
        "season": snapshot.season,
        "accepted_event_count": len(snapshot.accepted_events),
        "quarantine_record_count": len(snapshot.quarantine_records),
        "reconciliation_status": snapshot.reconciliation["status"],
        "snapshot_path": str(snapshot.snapshot_path),
        "summary": (
            f"inspect season={snapshot.season} "
            f"accepted={len(snapshot.accepted_events)} "
            f"quarantine={len(snapshot.quarantine_records)} "
            f"status={snapshot.reconciliation['status']} "
            f"id={snapshot.ingestion_id} "
            f"path={snapshot.snapshot_path}"
        ),
    }


def _verify(args: argparse.Namespace, data_dir: Path) -> dict[str, Any]:
    snapshot = load_current_nfl_snapshot(data_dir=data_dir, season=args.season)
    return {
        "ok": True,
        "command": "verify",
        "verified": True,
        "ingestion_id": snapshot.ingestion_id,
        "season": snapshot.season,
        "accepted_event_count": len(snapshot.accepted_events),
        "quarantine_record_count": len(snapshot.quarantine_records),
        "reconciliation_status": snapshot.reconciliation["status"],
        "snapshot_path": str(snapshot.snapshot_path),
        "summary": (
            f"verified season={snapshot.season} "
            f"id={snapshot.ingestion_id} "
            f"path={snapshot.snapshot_path}"
        ),
    }


def _acquisition_payload(
    result: AcquisitionResult, *, dataset: str, season: int | None
) -> dict[str, Any]:
    manifest = result.manifest
    return {
        "ok": True,
        "command": "acquire",
        "dataset": dataset,
        "season": season,
        "sha256": manifest.sha256,
        "row_count": manifest.row_count,
        "byte_size": manifest.byte_size,
        "local_path": manifest.local_path,
        "reused_snapshot": result.reused_snapshot,
        "checksum_verification": result.checksum_verification,
        "summary": (
            f"{dataset} sha256={manifest.sha256} "
            f"rows={manifest.row_count} "
            f"reused={result.reused_snapshot} "
            f"path={manifest.local_path}"
        ),
    }


def _run_id() -> str:
    return f"cli-{uuid.uuid4().hex[:16]}"


def _write_success(
    stream: TextIO, payload: dict[str, Any], *, json_output: bool
) -> None:
    if json_output:
        stream.write(json.dumps(payload, sort_keys=True) + "\n")
        return
    stream.write(str(payload["summary"]) + "\n")


def _write_error(stream: TextIO, message: str, *, json_output: bool) -> None:
    if json_output:
        stream.write(json.dumps({"ok": False, "error": message}, sort_keys=True) + "\n")
        return
    stream.write(message + "\n")


if __name__ == "__main__":
    raise SystemExit(main())
