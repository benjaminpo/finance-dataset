#!/usr/bin/env python3
"""Fill the gaps in the older crypto intraday bars from Bitstamp.

The 1m and 60m files of five coins start with single-exchange bars that came
from Bitstamp and stop in February 2022; Yahoo's bars start in 2026. Yahoo
cannot serve the years between, but Bitstamp's public API still does.

Only bars missing before the first Yahoo bar are added. Stored bars are never
changed, so the script can be run again.

    python scripts/backfill_crypto_history.py --data-dir data --interval 60m
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.fetcher import (  # noqa: E402
    _csv_path_intraday,
    _merge_ohlcv_frames,
    _read_ohlcv_csv,
    _write_ohlcv_csv,
)

TICKERS = ("BTC-USD", "ETH-USD", "LTC-USD", "XRP-USD", "BCH-USD")
STEP_SECONDS = {"1m": 60, "60m": 3600}
# First bar that came from Yahoo; everything before it is Bitstamp's.
YAHOO_START = {
    "1m": pd.Timestamp("2026-09-22T02:42:00Z"),
    "60m": pd.Timestamp("2026-07-31T00:00:00Z"),
}
API_URL = "https://www.bitstamp.net/api/v2/ohlc/{pair}/?step={step}&limit={limit}&start={start}"
MAX_BARS = 1000  # per request
# Bitstamp allows 10,000 requests per 10 minutes; stay below that.
REQUEST_INTERVAL_SECONDS = 0.08
WORKERS = 6
RETRIES = 5

Fetch = Callable[[str, int, int, int], list[dict]]

_throttle = threading.Lock()
_next_request = 0.0


def _wait_for_turn() -> None:
    global _next_request
    with _throttle:
        now = time.monotonic()
        turn = max(now, _next_request)
        _next_request = turn + REQUEST_INTERVAL_SECONDS
    time.sleep(turn - now)


def fetch_bars(ticker: str, step: int, start: int, limit: int) -> list[dict]:
    """Return up to *limit* raw Bitstamp bars from the epoch second *start*."""
    url = API_URL.format(
        pair=ticker.replace("-", "").lower(), step=step, limit=limit, start=start
    )
    for attempt in range(RETRIES):
        _wait_for_turn()
        try:
            with urllib.request.urlopen(url, timeout=30) as response:
                return json.load(response)["data"]["ohlc"]
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            code = getattr(exc, "code", None)
            permanent = code is not None and code != 429 and code < 500
            if permanent or attempt == RETRIES - 1:
                raise
            time.sleep(2**attempt)
    raise AssertionError("unreachable")


def missing_ranges(
    index: pd.DatetimeIndex, step: int, end: pd.Timestamp
) -> list[tuple[int, int]]:
    """Return (first missing epoch second, bar count) for each gap before *end*."""
    if index.empty:
        return []
    seconds = [int(ts.timestamp()) for ts in _gap_edges(index, step, end)]
    return [
        (left + step, (right - left) // step - 1)
        for left, right in zip(seconds[::2], seconds[1::2])
    ]


def _gap_edges(
    index: pd.DatetimeIndex, step: int, end: pd.Timestamp
) -> list[pd.Timestamp]:
    """Bars on each side of every gap, flattened as left, right, left, right."""
    stored = index[index < end].append(pd.DatetimeIndex([end]))
    if len(stored) < 2:
        return []
    wide = (stored[1:] - stored[:-1]) > pd.Timedelta(seconds=step)
    return [ts for pair in zip(stored[:-1][wide], stored[1:][wide]) for ts in pair]


def to_frame(bars: list[dict]) -> pd.DataFrame:
    """Convert Bitstamp bars to the dataset's columns, with volume in US dollars."""
    raw = pd.DataFrame(bars).astype(float)
    frame = pd.DataFrame(
        {
            "Open": raw["open"],
            "High": raw["high"],
            "Low": raw["low"],
            "Close": raw["close"],
            "Adj Close": raw["close"],
            # The stored bars also hold coin volume times the closing price.
            "Volume": (raw["volume"] * raw["close"]).round().astype("int64"),
        }
    )
    frame.index = pd.DatetimeIndex(
        pd.to_datetime(raw["timestamp"].astype("int64"), unit="s", utc=True),
        name="Datetime",
    )
    return frame


def download(
    ticker: str, step: int, ranges: list[tuple[int, int]], fetch: Fetch = fetch_bars
) -> pd.DataFrame:
    """Download the bars of *ranges*, leaving out any bar outside them."""
    requests = [
        (start + offset * step, min(MAX_BARS, count - offset))
        for start, count in ranges
        for offset in range(0, count, MAX_BARS)
    ]

    def one(request: tuple[int, int]) -> list[dict]:
        start, limit = request
        stop = start + limit * step
        return [
            bar
            for bar in fetch(ticker, step, start, limit)
            if start <= int(bar["timestamp"]) < stop
        ]

    with ThreadPoolExecutor(WORKERS) as pool:
        bars = [bar for chunk in pool.map(one, requests) for bar in chunk]
    return to_frame(bars) if bars else pd.DataFrame()


def backfill_file(
    data_dir: Path, ticker: str, interval: str, *, dry_run: bool = False, fetch: Fetch = fetch_bars
) -> tuple[int, int]:
    """Fill one CSV; return (bars added, bars still missing)."""
    path = _csv_path_intraday(data_dir, "crypto", interval, ticker)
    stored = _read_ohlcv_csv(path)
    if stored.empty:
        raise FileNotFoundError(f"No bars in {path}")
    step, end = STEP_SECONDS[interval], YAHOO_START[interval]

    ranges = missing_ranges(stored.index, step, end)
    missing = sum(count for _, count in ranges)
    if dry_run or not missing:
        return 0, missing

    added = download(ticker, step, ranges, fetch)
    # Stored bars go last so they win over downloaded ones.
    combined = _merge_ohlcv_frames([added, stored])
    temporary = path.with_suffix(".csv.tmp")
    _write_ohlcv_csv(combined, temporary)
    temporary.replace(path)
    left = sum(count for _, count in missing_ranges(combined.index, step, end))
    return len(combined) - len(stored), left


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    parser.add_argument("--interval", choices=sorted(STEP_SECONDS), action="append")
    parser.add_argument("--ticker", choices=TICKERS, action="append")
    parser.add_argument("--dry-run", action="store_true", help="Only count missing bars")
    args = parser.parse_args(argv)

    incomplete = False
    for interval in args.interval or ["60m"]:
        for ticker in args.ticker or TICKERS:
            added, left = backfill_file(
                args.data_dir, ticker, interval, dry_run=args.dry_run
            )
            print(f"{ticker} [{interval}]: added {added}, still missing {left}", flush=True)
            incomplete |= left > 0
    return 1 if incomplete and not args.dry_run else 0


if __name__ == "__main__":
    sys.exit(main())
