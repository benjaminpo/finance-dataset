"""Sector / industry lookup for stock tickers, stored in one ``profiles.csv``.

Yahoo needs one request per ticker, and sectors rarely change, so each run only
fetches some tickers that have no row yet plus some rows that are due a refresh.
"""

from __future__ import annotations

import logging
import os
import random
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import yfinance as yf
from yfinance.exceptions import YFRateLimitError

from scripts.kaggle_util import PROFILES_NAME
from src.fetcher import DEFAULT_WORKERS, REQUEST_DELAY_SECONDS, load_tickers

logger = logging.getLogger(__name__)

PROFILE_COLUMNS = ["Symbol", "AssetClass", "Sector", "Industry", "UpdatedAt"]

# Yahoo has no sector or industry for indices, rates, futures, crypto or FX.
STOCK_CLASS_PREFIX = "stocks_"

DEFAULT_MAX_NEW = 5000
DEFAULT_MAX_REFRESH = 1000
DEFAULT_REFRESH_DAYS = 30

# Give up on the run once Yahoo has clearly started rate limiting.
MAX_RATE_LIMIT_ERRORS = 5
# Save progress so an interrupted run keeps what it already fetched.
CHECKPOINT_EVERY = 500

_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

Profiles = dict[str, dict[str, str]]


def load_profiles(path: Path) -> Profiles:
    """Read *path* into ``{symbol: row}``; a missing file is empty."""
    if not path.is_file():
        return {}
    # keep_default_na=False: "NA" and "NAN" are valid ticker text, not blanks.
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    missing = [name for name in PROFILE_COLUMNS if name not in df.columns]
    if missing:
        # Raise rather than start over, which would discard the history.
        raise ValueError(f"{path} is missing columns: {', '.join(missing)}")
    return {row["Symbol"]: row for row in df[PROFILE_COLUMNS].to_dict("records")}


def save_profiles(profiles: Profiles, path: Path) -> None:
    """Write *profiles* sorted by asset class and symbol, replacing atomically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = sorted(profiles.values(), key=lambda r: (r["AssetClass"], r["Symbol"]))
    tmp = path.with_name(path.name + ".tmp")
    pd.DataFrame(rows, columns=PROFILE_COLUMNS).to_csv(
        tmp, index=False, lineterminator="\n"
    )
    os.replace(tmp, path)


def fetch_profile(symbol: str) -> tuple[str, str]:
    """
    Return ``(sector, industry)`` from Yahoo; blank when Yahoo has none (ETFs).

    Raises ``LookupError`` when Yahoo returned no quote. yfinance reports that as
    a near-empty dict, which must not be mistaken for a ticker without a sector.
    """
    info = yf.Ticker(symbol).info or {}
    if not info.get("quoteType"):
        raise LookupError("no profile returned")
    return (
        str(info.get("sector") or "").strip(),
        str(info.get("industry") or "").strip(),
    )


def select_symbols(
    symbols: list[str],
    profiles: Profiles,
    *,
    now: datetime,
    max_new: int = DEFAULT_MAX_NEW,
    max_refresh: int = DEFAULT_MAX_REFRESH,
    refresh_days: int = DEFAULT_REFRESH_DAYS,
) -> tuple[list[str], list[str]]:
    """
    Choose ``(new, due)`` symbols to request in this run.

    Both picks are random, seeded by date. A fixed order would let tickers that
    always fail (delisted ones) use up the limit every day.
    """
    cutoff = (now - timedelta(days=refresh_days)).strftime(_TIMESTAMP_FORMAT)
    new = [s for s in symbols if s not in profiles]
    # UpdatedAt has a fixed UTC format, so text order is time order.
    due = [s for s in symbols if s in profiles and profiles[s]["UpdatedAt"] < cutoff]
    rng = random.Random(now.strftime("%Y-%m-%d"))
    return (
        rng.sample(new, min(max_new, len(new))),
        rng.sample(due, min(max_refresh, len(due))),
    )


def update_profiles(
    config_path: Path,
    data_dir: Path,
    *,
    asset_classes: tuple[str, ...] | None = None,
    max_new: int = DEFAULT_MAX_NEW,
    max_refresh: int = DEFAULT_MAX_REFRESH,
    refresh_days: int = DEFAULT_REFRESH_DAYS,
    workers: int = DEFAULT_WORKERS,
    sleep_seconds: float = REQUEST_DELAY_SECONDS,
    fetch: Callable[[str], tuple[str, str]] | None = None,
) -> dict[str, int]:
    """
    Update ``data_dir/profiles.csv`` in place and return run counts.

    A failed request leaves any existing row untouched. Rows for tickers that
    left the config are kept, as their price files are. *asset_classes* limits
    the lookups to one market.
    """
    fetch = fetch or fetch_profile
    path = Path(data_dir) / PROFILES_NAME
    profiles = load_profiles(path)
    class_of = {
        symbol: asset_class
        for asset_class, symbols in load_tickers(Path(config_path)).items()
        if asset_class.startswith(STOCK_CLASS_PREFIX)
        and (asset_classes is None or asset_class in asset_classes)
        for symbol in symbols
    }
    new, due = select_symbols(
        list(class_of),
        profiles,
        now=datetime.now(timezone.utc),
        max_new=max_new,
        max_refresh=max_refresh,
        refresh_days=refresh_days,
    )
    logger.info("Profiles: %d known, fetching %d new + %d due", len(profiles), len(new), len(due))

    stop = threading.Event()

    def job(symbol: str) -> tuple[str, str] | None:
        if stop.is_set():
            return None
        try:
            return fetch(symbol)
        finally:
            if sleep_seconds > 0:
                time.sleep(sleep_seconds)

    counts = {"updated": 0, "failed": 0, "skipped": 0}
    rate_limited = 0
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures = {pool.submit(job, symbol): symbol for symbol in new + due}
        for future in as_completed(futures):
            symbol = futures[future]
            try:
                result = future.result()
            except Exception as exc:  # noqa: BLE001 — one ticker must not end the run
                counts["failed"] += 1
                logger.warning("Profile failed for %s: %s", symbol, exc)
                if isinstance(exc, YFRateLimitError):
                    rate_limited += 1
                    if rate_limited >= MAX_RATE_LIMIT_ERRORS and not stop.is_set():
                        logger.warning("Yahoo is rate limiting; stopping early")
                        stop.set()
                continue
            if result is None:
                counts["skipped"] += 1
                continue
            old = profiles.get(symbol, {})
            profiles[symbol] = {
                "Symbol": symbol,
                "AssetClass": class_of[symbol],
                # Yahoo sometimes omits a field; keep the value we already had.
                "Sector": result[0] or old.get("Sector", ""),
                "Industry": result[1] or old.get("Industry", ""),
                "UpdatedAt": datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT),
            }
            counts["updated"] += 1
            if counts["updated"] % CHECKPOINT_EVERY == 0:
                save_profiles(profiles, path)

    if counts["updated"]:
        save_profiles(profiles, path)
    counts["total"] = len(profiles)
    counts["missing"] = sum(1 for symbol in class_of if symbol not in profiles)
    return counts
