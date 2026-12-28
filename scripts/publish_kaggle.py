#!/usr/bin/env python3
"""Publish local OHLCV CSVs under data/ as a new Kaggle dataset version."""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from scripts.kaggle_util import (
    DAILY_HANDLE,
    INTRADAY_INTERVALS,
    METADATA_NAME,
    PROFILES_NAME,
    PULL_STATE_NAME,
    SLICES,
    asset_class_ignore_patterns,
    clear_pull_state,
    count_data_files,
    count_data_files_by_interval,
    get_dataset_snapshot,
    has_kaggle_credentials,
    interval_ignore_patterns,
    is_missing_dataset_error,
    read_pull_state,
    resolve_cli_slice,
    retry_rate_limit,
    set_dataset_details,
    wait_until_ready,
    write_pull_state,
)
from scripts.quality_check import DEFAULT_QUALITY_SAMPLE, check_ohlcv_tree
from src.fetcher import consolidate_intraday_layout
from src.markets import MARKETS

DEFAULT_HANDLE = DAILY_HANDLE
DEFAULT_DATA_DIR = "data"
DEFAULT_METADATA = "config/kaggle/dataset-metadata.json"
DEFAULT_READY_TIMEOUT_SEC = 14400
DEFAULT_READY_POLL_SEC = 60
BASE_IGNORE_PATTERNS = [".DS_Store", ".gitkeep", "**/__pycache__/", "*.pyc", PULL_STATE_NAME]


def _datasets_table_rows(current: str | None) -> str:
    """One row per market linking its daily and intraday datasets; *current* is in bold."""
    rows = []
    for item in MARKETS.values():
        cells = [f"**{item.label}**" if item.key == current else item.label]
        for name in ("daily", "intraday"):
            if name in item.slices:
                handle = f"{SLICES[name].handle}{item.suffix}"
                slug = handle.split("/", 1)[-1]
                cells.append(f"[{slug}](https://www.kaggle.com/datasets/{handle})")
            else:
                cells.append("—")
        rows.append(f"| {' | '.join(cells)} |")
    return "\n".join(rows)


def _render_metadata(text: str, market: str | None) -> str:
    """Fill the ``{{…}}`` placeholders in a metadata string for *market*."""
    selected = [MARKETS[market]] if market else list(MARKETS.values())
    coverage = {name: text for item in selected for name, text in item.coverage.items()}
    values = {
        "label": selected[0].label if market else "Global Markets",
        "base_class": next(iter(coverage)),
        "coverage": "\n".join(f"| `{name}/` | {what} |" for name, what in coverage.items()),
        "datasets": _datasets_table_rows(market),
        "intraday_notes": (
            f"{selected[0].intraday_notes}\n\n" if market and selected[0].intraday_notes else ""
        ),
    }
    for name, value in values.items():
        text = text.replace("{{" + name + "}}", value)
    return text


def load_metadata(path: Path, handle: str, market: str | None = None) -> dict:
    meta = json.loads(path.read_text(encoding="utf-8"))
    for key in ("title", "subtitle", "description"):
        if key in meta:
            meta[key] = _render_metadata(meta[key], market)
    if market:
        meta["id"] = handle
    if "id" not in meta:
        meta["id"] = handle
    if "title" not in meta:
        meta["title"] = handle.split("/", 1)[-1].replace("-", " ").title()
    if "licenses" not in meta:
        meta["licenses"] = [{"name": "CC0-1.0"}]
    return meta


def write_upload_metadata(
    data_dir: Path,
    metadata_path: Path,
    handle: str,
    *,
    intervals: tuple[str, ...] | None = None,
    asset_classes: tuple[str, ...] | None = None,
    market: str | None = None,
) -> Path:
    """Write dataset-metadata.json into *data_dir* for the Kaggle upload API."""
    if not data_dir.is_dir():
        raise FileNotFoundError(f"Data directory not found: {data_dir}")
    n_files = count_data_files(data_dir, intervals=intervals, asset_classes=asset_classes)
    if n_files == 0:
        raise FileNotFoundError(f"No data files to publish under {data_dir}")

    dest = data_dir / METADATA_NAME
    meta = load_metadata(metadata_path, handle, market)
    dest.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    return dest


def _intraday_intervals_to_consolidate(
    include_intervals: tuple[str, ...] | None,
) -> tuple[str, ...] | None:
    """Return intradaily intervals to consolidate when publishing that slice."""
    if include_intervals is None:
        # Full-tree / unspecified publishes leave layout alone; CI always passes
        # --slice intraday (explicit include_intervals).
        return None
    selected = tuple(i for i in include_intervals if i in INTRADAY_INTERVALS)
    return selected or None


def _refresh_pull_state_after_consolidate(
    data_dir: Path,
    *,
    intervals: tuple[str, ...] | None,
    asset_classes: tuple[str, ...] | None = None,
) -> None:
    """Rewrite pull-state counts after a dated→consolidated migration."""
    state = read_pull_state(data_dir)
    if not state:
        return
    handle = str(state.get("handle") or "")
    version = int(state.get("version") or 0)
    if not handle or version <= 0:
        clear_pull_state(data_dir)
        return
    write_pull_state(
        data_dir,
        handle,
        version,
        count_data_files(data_dir, intervals=intervals, asset_classes=asset_classes),
        intervals=intervals,
        asset_classes=asset_classes,
    )


def _guard_other_markets(
    data_dir: Path,
    asset_classes: tuple[str, ...] | None,
    *,
    allow_shrink: bool,
) -> None:
    """Refuse to drop markets that the pulled version still holds."""
    state = read_pull_state(data_dir)
    if asset_classes is None or not state:
        return
    dropped = {
        name: count
        for name, count in (state.get("asset_class_counts") or {}).items()
        if name not in asset_classes and int(count) > 0
    }
    if not dropped:
        return
    details = ", ".join(f"{name} ({count})" for name, count in sorted(dropped.items()))
    msg = (
        f"{state.get('handle')} v{state.get('version')} also holds other markets: {details}. "
        f"Publishing only {', '.join(asset_classes)} would remove them."
    )
    if allow_shrink:
        print(f"WARNING: {msg} Continuing because --allow-shrink was set.", flush=True)
        return
    raise RuntimeError(
        f"Refusing to publish: {msg} Run scripts/split_kaggle_datasets.py first."
    )


@contextmanager
def _only_market_profiles(
    data_dir: Path, asset_classes: tuple[str, ...] | None
) -> Iterator[bool]:
    """
    Cut profiles.csv down to *asset_classes* while uploading, then restore it.

    Yields False when no row is left, so the file should not be uploaded.
    """
    path = data_dir / PROFILES_NAME
    if asset_classes is None or not path.is_file():
        yield True
        return
    original = path.read_bytes()
    with path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        fields = list(reader.fieldnames or [])
        rows = [row for row in reader if row.get("AssetClass") in asset_classes]
    try:
        with path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fields, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        yield bool(rows)
    finally:
        path.write_bytes(original)


def _guard_no_shrink(
    data_dir: Path,
    n_files: int,
    *,
    allow_shrink: bool,
    required_intervals: tuple[str, ...] = (),
    include_intervals: tuple[str, ...] | None = None,
    asset_classes: tuple[str, ...] | None = None,
) -> None:
    """Refuse to publish a tree missing required or previously pulled intervals."""
    current_intervals = count_data_files_by_interval(
        data_dir, intervals=include_intervals, asset_classes=asset_classes
    )
    missing = [interval for interval in required_intervals if current_intervals.get(interval, 0) == 0]
    if missing:
        raise RuntimeError(
            "Refusing to publish: required interval data is missing: "
            f"{', '.join(missing)}. Rebuild that slice before publishing."
        )

    state = read_pull_state(data_dir)
    if not state:
        return
    pulled = int(state.get("file_count") or 0)
    pulled_intervals = {
        str(interval): int(count)
        for interval, count in (state.get("interval_counts") or {}).items()
    }
    if include_intervals is not None:
        allowed = set(include_intervals)
        pulled_intervals = {
            interval: count
            for interval, count in pulled_intervals.items()
            if interval in allowed
        }
        # Compare only against pulled files that belong to this slice
        # (older combined pulls may include the other slice).
        pulled = sum(pulled_intervals.values())
    reduced_intervals = {
        interval: (count, current_intervals.get(interval, 0))
        for interval, count in pulled_intervals.items()
        if current_intervals.get(interval, 0) < count
    }
    if (pulled <= 0 or n_files >= pulled) and not reduced_intervals:
        return
    msg = (
        f"Refusing to publish {n_files} file(s): this job pulled {pulled} file(s) "
        f"from {state.get('handle')} v{state.get('version')}. Publishing fewer "
        "files would wipe data on Kaggle."
    )
    if reduced_intervals:
        details = ", ".join(
            f"{interval} {before}->{after}"
            for interval, (before, after) in sorted(reduced_intervals.items())
        )
        msg += f" Reduced interval counts: {details}."
    if allow_shrink:
        print(f"WARNING: {msg} Continuing because --allow-shrink was set.", flush=True)
        return
    raise RuntimeError(msg)


def update_details(handle: str, meta: dict) -> None:
    """Set the dataset's tags and description on Kaggle to those in *meta*."""
    changed = set_dataset_details(
        handle,
        tags=meta.get("keywords") or [],
        description=meta.get("description") or "",
    )
    state = "updated" if changed else "already up to date"
    print(f"Tags and description of {handle}: {state}", flush=True)


def _update_details_after_upload(handle: str, meta: dict) -> None:
    """
    Update the dataset's page after an upload.

    An upload never sends the description, and can clear the tags. The data is
    already published by now, so a failure is only a warning: failing the job
    would mean uploading everything again.
    """
    try:
        update_details(handle, meta)
    except Exception as exc:  # noqa: BLE001 — never fail a finished upload over page text
        # The ::warning:: form shows up on the GitHub Actions run page.
        prefix = "::warning::" if os.environ.get("GITHUB_ACTIONS") else "WARNING: "
        message = " ".join(str(exc).split())
        print(
            f"{prefix}Could not set the tags and description of {handle}: {message}",
            flush=True,
        )


def publish(
    handle: str = DEFAULT_HANDLE,
    data_dir: str | Path = DEFAULT_DATA_DIR,
    metadata: str | Path = DEFAULT_METADATA,
    version_notes: str | None = None,
    *,
    dry_run: bool = False,
    wait_ready: bool = True,
    ready_timeout_sec: float = DEFAULT_READY_TIMEOUT_SEC,
    ready_poll_sec: float = DEFAULT_READY_POLL_SEC,
    allow_shrink: bool = False,
    required_intervals: tuple[str, ...] = (),
    include_intervals: tuple[str, ...] | None = None,
    skip_quality_check: bool = False,
    quality_sample: int = DEFAULT_QUALITY_SAMPLE,
    asset_classes: tuple[str, ...] | None = None,
    market: str | None = None,
) -> str:
    """
    Upload *data_dir* as a new version of the Kaggle dataset *handle*.

    When *include_intervals* is set, only those interval directories are counted
    and uploaded (other known intervals are ignored via kagglehub patterns).
    *asset_classes* does the same for the top-level directories, and *market*
    fills in the metadata text.

    Before upload, CSVs are checked for an OHLCV header, a usable first bar,
    and (for a sample of files) sorted unique timestamps and High/Low consistency.

    After it, the dataset's tags and description are set from *metadata*.

    Returns the version notes used for the upload.
    """
    data_path = Path(data_dir)
    meta_path = Path(metadata)
    if not meta_path.is_file():
        raise FileNotFoundError(f"Metadata file not found: {meta_path}")
    if not has_kaggle_credentials() and not dry_run:
        raise RuntimeError(
            "Missing Kaggle credentials. Set KAGGLE_API_TOKEN "
            "(or KAGGLE_USERNAME + KAGGLE_KEY), or place credentials in ~/.kaggle/."
        )

    # Intraday: collapse legacy dated day CSVs into one cumulative file per
    # ticker before counting/uploading (keeps Kaggle Ready indexing tractable).
    consolidate_intervals = _intraday_intervals_to_consolidate(include_intervals)
    if consolidate_intervals:
        stats = consolidate_intraday_layout(
            data_path, intervals=consolidate_intervals
        )
        removed = int(stats.get("dated_files_removed", 0))
        consolidated = int(stats.get("tickers_consolidated", 0))
        if removed or consolidated:
            print(
                "Consolidated intradaily layout: "
                f"dated_removed={removed} tickers_merged={consolidated}",
                flush=True,
            )
        # Sync pull-state counts even when shards already consolidated (removed=0),
        # otherwise the shrink guard still sees the pre-migration file count.
        _refresh_pull_state_after_consolidate(
            data_path, intervals=include_intervals, asset_classes=asset_classes
        )

    n_files = count_data_files(
        data_path, intervals=include_intervals, asset_classes=asset_classes
    )
    if n_files == 0:
        raise FileNotFoundError(f"No data files to publish under {data_path}")
    _guard_other_markets(data_path, asset_classes, allow_shrink=allow_shrink)
    _guard_no_shrink(
        data_path,
        n_files,
        allow_shrink=allow_shrink,
        required_intervals=required_intervals,
        include_intervals=include_intervals,
        asset_classes=asset_classes,
    )
    if skip_quality_check:
        print(
            "WARNING: Skipping OHLCV quality check because "
            "--skip-quality-check was set.",
            flush=True,
        )
    else:
        check_ohlcv_tree(
            data_path,
            intervals=include_intervals,
            asset_classes=asset_classes,
            sample_size=quality_sample,
            repair_missing_prices=True,
        )

    date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    notes = version_notes or f"OHLCV refresh {date} ({n_files} file(s))"
    if f"{n_files} file" not in notes:
        notes = f"{notes} ({n_files} file(s))"

    ignore_patterns = list(BASE_IGNORE_PATTERNS)
    if include_intervals is not None:
        ignore_patterns.extend(interval_ignore_patterns(include_intervals))
    if asset_classes is not None:
        ignore_patterns.extend(asset_class_ignore_patterns(data_path, asset_classes))

    # Use max_version (not current) so the next upload number skips prior failures
    # ahead of the READY current (e.g. current=11, failed=12/13 → next is 14).
    before_max_version = 0
    if not dry_run:
        try:
            before_max_version = get_dataset_snapshot(handle).max_version
        except Exception as exc:  # noqa: BLE001 — first create has no dataset yet
            if not is_missing_dataset_error(exc):
                print(f"WARNING: could not read current Kaggle version ({exc})", flush=True)

    meta_dest = write_upload_metadata(
        data_path,
        meta_path,
        handle,
        intervals=include_intervals,
        asset_classes=asset_classes,
        market=market,
    )
    try:
        if dry_run:
            print(f"[dry-run] Would upload {n_files} file(s) to {handle}")
            print(f"[dry-run] Upload root: {data_path.resolve()}")
            if include_intervals is not None:
                print(f"[dry-run] Intervals: {', '.join(include_intervals)}")
            if asset_classes is not None:
                print(f"[dry-run] Asset classes: {', '.join(asset_classes)}")
            print(f"[dry-run] Version notes: {notes}")
            return notes

        import kagglehub
        from kagglehub.exceptions import BackendError

        print(
            f"Uploading {n_files} file(s) to https://www.kaggle.com/datasets/{handle} ...",
            flush=True,
        )
        upload_started = time.monotonic()
        try:
            with _only_market_profiles(data_path, asset_classes) as has_profiles:
                if not has_profiles:
                    ignore_patterns.append(PROFILES_NAME)
                retry_rate_limit(
                    lambda: kagglehub.dataset_upload(
                        handle,
                        str(data_path),
                        version_notes=notes,
                        ignore_patterns=ignore_patterns,
                    ),
                    f"upload to {handle}",
                )
        except BackendError as exc:
            message = str(exc)
            if "Incompatible Dataset Type" in message:
                raise RuntimeError(
                    f"Kaggle rejected a new version of {handle}: Incompatible Dataset Type.\n"
                    "The existing dataset is almost certainly a GitHub-synced (or otherwise "
                    "non-file) dataset, not a normal file upload — check the Data Explorer: "
                    "repo files (README, src/, …) instead of OHLCV CSVs.\n"
                    "Fix: delete that dataset on Kaggle (or publish to a new --handle / "
                    "KAGGLE_DATASET_HANDLE slug), then re-run so kagglehub can create a "
                    "file-based dataset."
                ) from exc
            raise
        upload_sec = time.monotonic() - upload_started
        print(
            f"Published {handle}: {notes} (upload took {upload_sec:.0f}s)",
            flush=True,
        )

        if wait_ready:
            target = before_max_version + 1 if before_max_version > 0 else None
            wait_started = time.monotonic()
            wait_until_ready(
                handle,
                min_version=target,
                timeout_sec=ready_timeout_sec,
                poll_sec=ready_poll_sec,
            )
            wait_sec = time.monotonic() - wait_started
            print(f"Kaggle processing finished in {wait_sec:.0f}s", flush=True)

        clear_pull_state(data_path)
        _update_details_after_upload(handle, load_metadata(meta_path, handle, market))
        return notes
    finally:
        meta_dest.unlink(missing_ok=True)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Publish data/ OHLCV CSVs to a Kaggle dataset version.",
    )
    parser.add_argument(
        "--slice",
        choices=sorted(["daily", "intraday"]),
        default=None,
        help="Publish daily or intradaily bars (needs --market; sets handle/metadata/intervals)",
    )
    parser.add_argument(
        "--market",
        choices=list(MARKETS),
        default=None,
        help="Market whose dataset to publish (with --slice)",
    )
    parser.add_argument(
        "--write-metadata",
        type=Path,
        default=None,
        metavar="DIR",
        help=(
            "Only write DIR/dataset-metadata.json for the chosen dataset, for use "
            "with `kaggle datasets metadata --update -p DIR`; uploads nothing"
        ),
    )
    parser.add_argument(
        "--update-details",
        action="store_true",
        help="Only set the dataset's tags and description on Kaggle; uploads nothing",
    )
    parser.add_argument(
        "--handle",
        default=None,
        help=f"Kaggle dataset handle (default: env or {DEFAULT_HANDLE})",
    )
    parser.add_argument(
        "--data-dir",
        default=DEFAULT_DATA_DIR,
        help="Local OHLCV root to upload (default: data)",
    )
    parser.add_argument(
        "--metadata",
        default=None,
        help=f"Path to dataset-metadata.json (default: {DEFAULT_METADATA})",
    )
    parser.add_argument(
        "--version-notes",
        default=None,
        help="Kaggle version notes (default: dated summary with file count)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate inputs and print plan without uploading",
    )
    parser.add_argument(
        "--no-wait-ready",
        action="store_true",
        help="Return immediately after upload without waiting for Ready",
    )
    parser.add_argument(
        "--ready-timeout-sec",
        type=float,
        default=DEFAULT_READY_TIMEOUT_SEC,
        help=f"Max seconds to wait for Ready (default: {DEFAULT_READY_TIMEOUT_SEC})",
    )
    parser.add_argument(
        "--ready-poll-sec",
        type=float,
        default=DEFAULT_READY_POLL_SEC,
        help=f"Seconds between Ready polls (default: {DEFAULT_READY_POLL_SEC})",
    )
    parser.add_argument(
        "--allow-shrink",
        action="store_true",
        help="Allow publishing fewer files than were pulled (dangerous)",
    )
    parser.add_argument(
        "--skip-quality-check",
        action="store_true",
        help="Publish even if OHLCV quality checks fail (dangerous)",
    )
    parser.add_argument(
        "--quality-sample",
        type=int,
        default=DEFAULT_QUALITY_SAMPLE,
        help=(
            "How many files to scan row-by-row "
            f"(default: {DEFAULT_QUALITY_SAMPLE}; smaller trees are fully scanned)"
        ),
    )
    parser.add_argument(
        "--require-intervals",
        nargs="+",
        default=None,
        help="Refuse to publish unless each listed interval has files",
    )
    parser.add_argument(
        "--include-intervals",
        nargs="+",
        default=None,
        help="Only count/upload these intervals (default: all, or slice intervals)",
    )
    return parser.parse_args(argv)


def _resolve_publish_args(args: argparse.Namespace) -> dict:
    slice_cfg = resolve_cli_slice(args.slice, args.market)
    handle = (
        args.handle
        or (slice_cfg.handle if slice_cfg else None)
        or os.environ.get("KAGGLE_DATASET_HANDLE")
        or DEFAULT_HANDLE
    )
    metadata = (
        args.metadata
        or (slice_cfg.metadata if slice_cfg else None)
        or DEFAULT_METADATA
    )
    if args.include_intervals is not None:
        include = tuple(args.include_intervals)
    elif slice_cfg is not None:
        include = slice_cfg.intervals
    else:
        include = None
    if args.require_intervals is not None:
        require = tuple(args.require_intervals)
    elif slice_cfg is not None:
        require = slice_cfg.require_intervals
    else:
        require = ()
    return {
        "handle": handle,
        "metadata": metadata,
        "include_intervals": include,
        "required_intervals": require,
        "asset_classes": slice_cfg.asset_classes if slice_cfg else None,
        "market": slice_cfg.market if slice_cfg else None,
    }


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        resolved = _resolve_publish_args(args)
        if args.write_metadata is not None:
            meta = load_metadata(
                Path(resolved["metadata"]), resolved["handle"], resolved["market"]
            )
            args.write_metadata.mkdir(parents=True, exist_ok=True)
            dest = args.write_metadata / METADATA_NAME
            dest.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
            print(f"Wrote {dest}")
            return 0
        if args.update_details:
            meta = load_metadata(
                Path(resolved["metadata"]), resolved["handle"], resolved["market"]
            )
            if args.dry_run:
                print(f"[dry-run] Would set the tags and description of {resolved['handle']}")
                return 0
            update_details(resolved["handle"], meta)
            return 0
        publish(
            handle=resolved["handle"],
            data_dir=args.data_dir,
            metadata=resolved["metadata"],
            version_notes=args.version_notes,
            dry_run=args.dry_run,
            wait_ready=not args.no_wait_ready,
            ready_timeout_sec=args.ready_timeout_sec,
            ready_poll_sec=args.ready_poll_sec,
            allow_shrink=args.allow_shrink,
            required_intervals=resolved["required_intervals"],
            include_intervals=resolved["include_intervals"],
            skip_quality_check=args.skip_quality_check,
            quality_sample=args.quality_sample,
            asset_classes=resolved["asset_classes"],
            market=resolved["market"],
        )
    except (FileNotFoundError, RuntimeError, OSError, TimeoutError, ValueError) as exc:
        print(exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
