#!/usr/bin/env python3
"""
One-time migration: split a multi-market Kaggle dataset into one per market.

Run it once per slice, in two phases:

  1. ``--phase create`` uploads every non-US market from the current dataset to
     its own new dataset. The current dataset is not changed. A re-run uploads
     only datasets that are missing or have no downloadable archive.
  2. ``--phase trim`` downloads each new dataset, checks that it holds every
     file, and only then republishes the current dataset with US data alone.

Keep the fetch workflows off (repository variable KAGGLE_MARKET_SPLIT unset)
until both slices are trimmed. Both phases can be re-run after a failure.

Usage:
  export KAGGLE_API_TOKEN=...
  python scripts/split_kaggle_datasets.py --slice daily --phase create --dry-run
  python scripts/split_kaggle_datasets.py --slice daily --phase create
  python scripts/split_kaggle_datasets.py --slice daily --phase trim
"""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from scripts.kaggle_util import (
    SLICES,
    DatasetSlice,
    count_data_files_by_asset_class,
    get_dataset_snapshot,
    get_slice,
    is_transient_dataset_access_error,
    iter_data_files,
    list_own_datasets,
    version_has_archive,
    wait_until_ready,
)
from scripts.publish_kaggle import publish
from scripts.pull_kaggle import _download_dataset, pull
from src.markets import BASE_MARKET, MARKETS, markets_for_slice

# Publishing may drop blank-price bars, so a copy can be slightly smaller.
MIN_SIZE_RATIO = 0.99


def _targets(slice_name: str) -> list[DatasetSlice]:
    return [
        get_slice(slice_name, market.key)
        for market in markets_for_slice(slice_name)
        if market.key != BASE_MARKET
    ]


def _pull_source(slice_name: str, data_dir: Path) -> dict[str, int]:
    """Pull the current dataset; return its file count per asset class."""
    source = get_slice(slice_name)
    print(f"=== Pulling {source.handle} ===", flush=True)
    if pull(handle=source.handle, data_dir=data_dir, intervals=source.intervals) <= 0:
        raise RuntimeError(f"No files pulled from {source.handle}")
    counts = count_data_files_by_asset_class(data_dir, intervals=source.intervals)
    known = {name for market in markets_for_slice(slice_name) for name in market.asset_classes}
    unknown = sorted(set(counts) - known)
    if unknown:
        # Trimming would silently drop these.
        raise RuntimeError(f"Asset classes without a market: {', '.join(unknown)}")
    return counts


def _publish_market(target: DatasetSlice, data_dir: Path, *, dry_run: bool, wait: bool) -> None:
    print(f"\n=== Publishing {target.name} → {target.handle} ===", flush=True)
    publish(
        handle=target.handle,
        data_dir=data_dir,
        metadata=target.metadata,
        version_notes=f"Split by market: {MARKETS[target.market].label} only",
        dry_run=dry_run,
        wait_ready=wait,
        allow_shrink=True,
        include_intervals=target.intervals,
        asset_classes=target.asset_classes,
        market=target.market,
    )


def _already_created(handle: str) -> bool:
    """
    True when *handle*, a dataset we own, needs no further upload.

    Kaggle sometimes marks a version ready but never builds its archive, which
    trim and the fetch jobs need. Only another version gets another archive.
    """
    try:
        snapshot = get_dataset_snapshot(handle)
    except Exception as exc:  # noqa: BLE001 — Kaggle answers 403 right after a create
        if is_transient_dataset_access_error(exc):
            return True
        raise
    if snapshot.max_version <= 0 or snapshot.max_version in snapshot.failed_versions:
        return False
    return not snapshot.is_ready or version_has_archive(handle, snapshot.current_version)


def create(slice_name: str, data_dir: Path, *, dry_run: bool = False) -> None:
    """Upload every non-US market to its own dataset."""
    owned: set[str] = set()
    if not dry_run:
        source = get_slice(slice_name).handle
        owned = list_own_datasets()
        if source not in owned:
            # A wrong or partial list would make existing datasets look missing.
            raise RuntimeError(f"Kaggle's list of your datasets does not include {source}")
    counts = _pull_source(slice_name, data_dir)
    for target in _targets(slice_name):
        if not any(counts.get(name) for name in target.asset_classes):
            raise RuntimeError(f"The source has no files for {target.name}")
        if target.handle in owned and _already_created(target.handle):
            print(f"\n=== {target.handle} is already complete; skipping ===", flush=True)
            continue
        # Kaggle processes the uploads side by side; wait for all of them below.
        _publish_market(target, data_dir, dry_run=dry_run, wait=False)
    if not dry_run:
        for target in _targets(slice_name):
            wait_until_ready(target.handle, min_version=1)


def _files(root: Path, target: DatasetSlice) -> dict[str, int]:
    return {
        path.relative_to(root).as_posix(): path.stat().st_size
        for path in iter_data_files(
            root, intervals=target.intervals, asset_classes=target.asset_classes
        )
    }


def verify_copy(source_dir: Path, copy_dir: Path, target: DatasetSlice) -> None:
    """Raise unless *copy_dir* holds everything *source_dir* has for *target*."""
    expected = _files(source_dir, target)
    actual = _files(copy_dir, target)
    missing = sorted(set(expected) - {name for name, size in actual.items() if size > 0})
    if missing:
        raise RuntimeError(
            f"{target.handle} lacks {len(missing)} of {len(expected)} file(s), "
            f"e.g. {', '.join(missing[:5])}. Nothing was trimmed."
        )
    want = sum(expected.values())
    have = sum(actual[name] for name in expected)
    if have < want * MIN_SIZE_RATIO:
        raise RuntimeError(
            f"{target.handle} holds {have} bytes, expected about {want}. Nothing was trimmed."
        )
    print(f"Verified {target.handle}: {len(expected)} file(s), {have} bytes", flush=True)


def trim(slice_name: str, data_dir: Path, *, dry_run: bool = False) -> None:
    """Verify every new dataset, then leave only US data in the current one."""
    base = get_slice(slice_name, BASE_MARKET)
    counts = _pull_source(slice_name, data_dir)
    if not set(counts) - set(base.asset_classes):
        print(f"{base.handle} already holds only {BASE_MARKET} data; nothing to do.", flush=True)
        return
    for target in _targets(slice_name):
        snapshot = wait_until_ready(target.handle)
        copy = _download_dataset(target.handle, force=True, version=snapshot.current_version)
        try:
            verify_copy(data_dir, copy, target)
        finally:
            shutil.rmtree(copy, ignore_errors=True)
    _publish_market(base, data_dir, dry_run=dry_run, wait=True)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Split a multi-market Kaggle dataset into one dataset per market.",
    )
    parser.add_argument("--slice", choices=sorted(SLICES), required=True)
    parser.add_argument(
        "--phase",
        choices=("create", "trim"),
        required=True,
        help="create = upload the new datasets; trim = verify them, then drop non-US data",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("data"),
        help="Working directory; must not hold bar files yet (default: data)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Pull and plan, upload nothing")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        if next(iter_data_files(args.data_dir), None) is not None:
            # Local files would be mixed into the published datasets.
            raise RuntimeError(f"{args.data_dir} already holds data files; use an empty --data-dir")
        phase = create if args.phase == "create" else trim
        phase(args.slice, args.data_dir, dry_run=args.dry_run)
    except Exception as exc:  # noqa: BLE001 — surface Kaggle HTTP errors cleanly
        print(exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
