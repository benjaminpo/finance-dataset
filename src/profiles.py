"""Sector / industry lookup for stock tickers, stored in one ``profiles.csv``.

Yahoo's screener lists every stock of an industry, up to 250 per request, so one
pass over the industries covers most tickers. It leaves out funds and a few
stocks. Those are looked up one by one, which costs several requests each, so a
run only takes some that have no row yet plus some that are due a refresh.
"""

from __future__ import annotations

import logging
import os
import random
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import yfinance as yf
from yfinance import EquityQuery
from yfinance.exceptions import YFRateLimitError

from scripts.kaggle_util import PROFILES_NAME
from src.fetcher import REQUEST_DELAY_SECONDS, load_tickers

logger = logging.getLogger(__name__)

PROFILE_COLUMNS = ["Symbol", "AssetClass", "Sector", "Industry", "UpdatedAt"]

# Yahoo has no sector or industry for indices, rates, futures, crypto or FX.
STOCK_CLASS_PREFIX = "stocks_"

# Yahoo ticker suffix → screener exchange codes. The US has no suffix.
EXCHANGES: dict[str, tuple[str, ...]] = {
    "": ("NMS", "NGM", "NCM", "NYQ", "ASE", "PCX", "BTS"),
    "KS": ("KSC",),
    "KQ": ("KOE",),
    "T": ("JPX",),
    "SS": ("SHH",),
    "SZ": ("SHZ",),
    "NS": ("NSI",),
    "TW": ("TAI",),
    "TO": ("TOR",),
    "V": ("VAN",),
    "AX": ("ASX",),
    "HK": ("HKG",),
    "AS": ("AMS",),
    "BR": ("BRU",),
    "DE": ("GER",),
    "F": ("FRA",),
    "HE": ("HEL",),
    "L": ("LSE",),
    "MC": ("MCE",),
    "MI": ("MIL",),
    "PA": ("PAR",),
    "ST": ("STO",),
    "SW": ("EBS",),
}
SCREEN_PAGE_SIZE = 250
SCREEN_ATTEMPTS = 3
SCREEN_RETRY_SECONDS = 5.0

DEFAULT_MAX_NEW = 300
DEFAULT_MAX_REFRESH = 100
DEFAULT_REFRESH_DAYS = 30
DEFAULT_WORKERS = 2

# Give up once this many industries fail in a row: Yahoo is refusing requests.
MAX_INDUSTRY_FAILURES = 3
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


def exchanges_for(symbols: Iterable[str]) -> list[str]:
    """Return the screener exchange codes that cover *symbols*."""
    suffixes = {symbol.rpartition(".")[2] if "." in symbol else "" for symbol in symbols}
    unknown = sorted(suffixes - EXCHANGES.keys())
    if unknown:
        logger.warning("No screener exchange for suffix(es): %s", ", ".join(unknown))
    return sorted({code for suffix in suffixes & EXCHANGES.keys() for code in EXCHANGES[suffix]})


def industries_by_sector() -> dict[str, list[str]]:
    """Return the sectors and industries the screener accepts."""
    valid = EquityQuery("eq", ["region", "us"]).valid_values["industry"]
    return {sector: sorted(names) for sector, names in sorted(valid.items())}


def screen_industry(exchanges: list[str], industry: str) -> list[str]:
    """Return every symbol Yahoo lists for *industry* on *exchanges*."""
    query = EquityQuery(
        "and",
        [
            EquityQuery("is-in", ["exchange", *exchanges]),
            EquityQuery("eq", ["industry", industry]),
        ],
    )
    symbols: list[str] = []
    while True:
        page = yf.screen(
            query,
            offset=len(symbols),
            size=SCREEN_PAGE_SIZE,
            sortField="ticker",
            sortAsc=True,
        )
        quotes = page.get("quotes") or []
        symbols.extend(quote["symbol"] for quote in quotes)
        if not quotes or len(symbols) >= int(page.get("total") or 0):
            return symbols


def screen_profiles(
    symbols: Iterable[str],
    *,
    screen: Callable[[list[str], str], list[str]] | None = None,
    sleep_seconds: float = REQUEST_DELAY_SECONDS,
    retry_seconds: float = SCREEN_RETRY_SECONDS,
) -> tuple[dict[str, tuple[str, str]], int]:
    """
    Look up *symbols* industry by industry.

    Returns ``({symbol: (sector, industry)}, industries not read)``. A symbol
    that is absent was not listed by Yahoo, or its industry could not be read.
    """
    screen = screen or screen_industry
    wanted = set(symbols)
    exchanges = exchanges_for(wanted)
    if not exchanges:
        return {}, 0
    todo = [(sector, name) for sector, names in industries_by_sector().items() for name in names]
    found: dict[str, tuple[str, str]] = {}
    done = failures_in_a_row = 0
    for sector, industry in todo:
        for attempt in range(1, SCREEN_ATTEMPTS + 1):
            try:
                listed = screen(exchanges, industry)
            except Exception as exc:  # noqa: BLE001 — one industry must not end the run
                logger.warning(
                    "Industry %s failed (attempt %d/%d): %s: %s",
                    industry,
                    attempt,
                    SCREEN_ATTEMPTS,
                    type(exc).__name__,
                    exc,
                )
                if attempt < SCREEN_ATTEMPTS:
                    time.sleep(retry_seconds * attempt)
                continue
            # The screener writes "Banks—Regional"; the profile page, and so the
            # rows stored so far, "Banks - Regional".
            name = industry.replace("—", " - ")
            found.update({s: (sector, name) for s in listed if s in wanted})
            done += 1
            failures_in_a_row = 0
            break
        else:
            failures_in_a_row += 1
            if failures_in_a_row >= MAX_INDUSTRY_FAILURES:
                logger.warning("%d industries in a row failed; stopping early", failures_in_a_row)
                break
        if sleep_seconds > 0:
            time.sleep(sleep_seconds)
    logger.info("Screener: %d of %d symbols in %d industries", len(found), len(wanted), done)
    return found, len(todo) - done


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
    screen: Callable[[list[str], str], list[str]] | None = None,
    retry_seconds: float = SCREEN_RETRY_SECONDS,
) -> dict[str, int]:
    """
    Update ``data_dir/profiles.csv`` in place and return run counts.

    A failed request leaves any existing row untouched. Rows for tickers that
    left the config are kept, as their price files are. *asset_classes* limits
    the lookups to one market. Single lookups are skipped when the screener could
    not be read to the end, because Yahoo is then refusing requests.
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
    counts = {"screened": 0, "unread_industries": 0, "updated": 0, "failed": 0, "skipped": 0}

    def store(symbol: str, sector: str, industry: str) -> None:
        old = profiles.get(symbol, {})
        profiles[symbol] = {
            "Symbol": symbol,
            "AssetClass": class_of[symbol],
            # Yahoo sometimes omits a field; keep the value we already had.
            "Sector": sector or old.get("Sector", ""),
            "Industry": industry or old.get("Industry", ""),
            "UpdatedAt": datetime.now(timezone.utc).strftime(_TIMESTAMP_FORMAT),
        }

    listed, counts["unread_industries"] = screen_profiles(
        class_of, screen=screen, sleep_seconds=sleep_seconds, retry_seconds=retry_seconds
    )
    for symbol, (sector, industry) in listed.items():
        store(symbol, sector, industry)
    counts["screened"] = len(listed)
    if listed:
        save_profiles(profiles, path)
    if counts["unread_industries"]:
        max_new = max_refresh = 0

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
            store(symbol, *result)
            counts["updated"] += 1
            if counts["updated"] % CHECKPOINT_EVERY == 0:
                save_profiles(profiles, path)

    if counts["updated"]:
        save_profiles(profiles, path)
    counts["total"] = len(profiles)
    counts["missing"] = sum(1 for symbol in class_of if symbol not in profiles)
    return counts
