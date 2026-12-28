#!/usr/bin/env python3
"""Refresh sector / industry for stock tickers in data/profiles.csv."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.fetcher import REQUEST_DELAY_SECONDS
from src.markets import MARKETS, get_market
from src.profiles import (
    DEFAULT_MAX_NEW,
    DEFAULT_MAX_REFRESH,
    DEFAULT_REFRESH_DAYS,
    DEFAULT_WORKERS,
    update_profiles,
)


def _non_negative_int(text: str) -> int:
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError("must be >= 0")
    return value


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Refresh sector / industry for stock tickers in profiles.csv.",
    )
    parser.add_argument("--config", type=Path, default=_ROOT / "config" / "tickers.yaml")
    parser.add_argument("--data-dir", type=Path, default=_ROOT / "data")
    parser.add_argument(
        "--market",
        choices=list(MARKETS),
        default=None,
        help="Only look up this market's tickers (default: all)",
    )
    parser.add_argument(
        "--max-new",
        type=_non_negative_int,
        default=DEFAULT_MAX_NEW,
        help=f"Max tickers the screener left out to look up one by one (default: {DEFAULT_MAX_NEW})",
    )
    parser.add_argument(
        "--max-refresh",
        type=_non_negative_int,
        default=DEFAULT_MAX_REFRESH,
        help=f"Max of their existing rows to refresh (default: {DEFAULT_MAX_REFRESH})",
    )
    parser.add_argument(
        "--refresh-days",
        type=_non_negative_int,
        default=DEFAULT_REFRESH_DAYS,
        help=f"Refresh rows older than this many days (default: {DEFAULT_REFRESH_DAYS})",
    )
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--sleep", type=float, default=REQUEST_DELAY_SECONDS)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    # yfinance logs every 404 as an error; update_profiles reports failures itself.
    logging.getLogger("yfinance").setLevel(logging.CRITICAL)
    if not args.config.exists():
        print(f"Config file not found: {args.config}", file=sys.stderr)
        return 1
    try:
        counts = update_profiles(
            args.config,
            args.data_dir,
            asset_classes=get_market(args.market).asset_classes if args.market else None,
            max_new=args.max_new,
            max_refresh=args.max_refresh,
            refresh_days=args.refresh_days,
            workers=args.workers,
            sleep_seconds=args.sleep,
        )
    except (OSError, ValueError) as exc:
        print(exc, file=sys.stderr)
        return 1
    print("Profiles: " + " ".join(f"{name}={n}" for name, n in counts.items()))
    stopped = counts["skipped"] > 0
    if (counts["unread_industries"] or stopped) and os.environ.get("GITHUB_ACTIONS") == "true":
        # The workflow lets this step fail, so make an incomplete run visible.
        print(
            f"::warning title=Profiles incomplete ({args.market or 'all'})::"
            f"{counts['missing']} ticker(s) have no profile; "
            f"{counts['unread_industries']} industries not read, "
            f"{counts['skipped']} lookups skipped"
        )
    # Same rule as src/main.py: non-zero only when every request failed.
    attempted = counts["unread_industries"] or counts["failed"]
    return 2 if attempted and not (counts["screened"] or counts["updated"]) else 0


if __name__ == "__main__":
    raise SystemExit(main())
