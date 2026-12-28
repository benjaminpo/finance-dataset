"""Tests for tickers downloaded from another Yahoo symbol (yahoo_symbols.yaml)."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from src.fetcher import (
    YAHOO_SYMBOLS_NAME,
    YahooSource,
    _safe_ticker_filename,
    clear_fetch_cache,
    load_tickers,
    load_yahoo_sources,
    run_pipeline,
    update_ticker_cumulative,
    update_ticker_snapshot,
)

CONFIG_DIR = Path(__file__).resolve().parents[1] / "config"
SOURCE = YahooSource("ARB11841-USD")


@pytest.fixture(autouse=True)
def _clear_cache():
    clear_fetch_cache()
    yield
    clear_fetch_cache()


def _bars(start: str, periods: int, price: float, freq: str = "D") -> pd.DataFrame:
    index = pd.date_range(start, periods=periods, freq=freq, tz="UTC", name="Datetime")
    columns = ["Open", "High", "Low", "Close", "Adj Close"]
    return pd.DataFrame({**dict.fromkeys(columns, price), "Volume": 1}, index=index)


def _store(data_dir: Path, interval: str, df: pd.DataFrame, name: str = "ARB-USD") -> Path:
    path = data_dir / "crypto" / interval / f"{name}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, date_format="%Y-%m-%dT%H:%M:%S%z")
    return path


def _read(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, index_col="Datetime", parse_dates=True)


# --- config ---------------------------------------------------------------


@pytest.mark.parametrize("name", ["tickers.yaml", "tickers_intraday.yaml"])
def test_every_mapped_ticker_is_configured(name: str) -> None:
    sources = load_yahoo_sources(CONFIG_DIR / YAHOO_SYMBOLS_NAME)
    crypto = load_tickers(CONFIG_DIR / name)["crypto"]
    assert sources and set(sources) <= set(crypto)
    assert len(crypto) == len(set(crypto)) == 45
    assert "MATIC-USD" not in crypto  # published history is frozen
    # A Yahoo symbol must not also be fetched under its own name.
    renamed = {s.symbol for ticker, s in sources.items() if s.symbol != ticker}
    assert not renamed & set(crypto)


def test_load_yahoo_sources(tmp_path: Path) -> None:
    path = tmp_path / YAHOO_SYMBOLS_NAME
    assert load_yahoo_sources(path) == {}
    path.write_text(
        "APT-USD:\n  yahoo: APT21794-USD\nOP-USD:\n  start: 2022-10-06\n",
        encoding="utf-8",
    )
    assert load_yahoo_sources(path) == {
        "APT-USD": YahooSource("APT21794-USD"),
        "OP-USD": YahooSource("OP-USD", pd.Timestamp("2022-10-06", tz="UTC")),
    }


@pytest.mark.parametrize("text", ["A-USD: B-USD\n", "A-USD:\n", "A-USD:\n  yaho: B\n"])
def test_load_yahoo_sources_rejects_bad_entries(tmp_path: Path, text: str) -> None:
    path = tmp_path / YAHOO_SYMBOLS_NAME
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ValueError, match="A-USD"):
        load_yahoo_sources(path)


# --- cumulative intervals ---------------------------------------------------


def test_cumulative_replaces_rows_of_the_old_coin(tmp_path: Path) -> None:
    path = _store(tmp_path, "1d", _bars("2017-11-09", 400, 0.0006))
    with patch("src.fetcher.fetch_history", return_value=_bars("2023-03-23", 30, 1.3)) as fetch:
        ok, msg = update_ticker_cumulative("ARB-USD", "crypto", "1d", tmp_path, source=SOURCE)
    assert ok and "ARB11841-USD" in msg
    fetch.assert_called_once_with("ARB11841-USD", "1d", period="max")
    out = _read(path)
    assert len(out) == 30
    assert set(out["Close"]) == {1.3}


def test_cumulative_drops_bars_before_start(tmp_path: Path) -> None:
    history = pd.concat([_bars("2022-08-01", 66, 0.0004), _bars("2022-10-06", 40, 0.85)])
    source = YahooSource("OP-USD", pd.Timestamp("2022-10-06", tz="UTC"))
    with patch("src.fetcher.fetch_history", return_value=history):
        ok, _ = update_ticker_cumulative("OP-USD", "crypto", "1d", tmp_path, source=source)
    assert ok
    out = _read(tmp_path / "crypto" / "1d" / "OP-USD.csv")
    assert out.index[0] == pd.Timestamp("2022-10-06", tz="UTC")
    assert set(out["Close"]) == {0.85}


@pytest.mark.parametrize("rows", [0, 1])
def test_cumulative_keeps_file_when_yahoo_returns_too_little(tmp_path: Path, rows: int) -> None:
    path = _store(tmp_path, "1d", _bars("2024-01-01", 100, 1.0))
    before = path.read_bytes()
    with patch("src.fetcher.fetch_history", return_value=_bars("2026-12-28", rows, 1.0)):
        ok, msg = update_ticker_cumulative("ARB-USD", "crypto", "1d", tmp_path, source=SOURCE)
    assert not ok and "ARB11841-USD" in msg
    assert path.read_bytes() == before


def test_short_quarterly_history_is_accepted(tmp_path: Path) -> None:
    with patch("src.fetcher.fetch_history", return_value=_bars("2026-06-01", 3, 1.0)):
        ok, _ = update_ticker_cumulative("ARB-USD", "crypto", "3mo", tmp_path, source=SOURCE)
    assert ok


# --- intraday ---------------------------------------------------------------


@pytest.mark.parametrize(
    "stored_start",
    ["2026-12-20 00:00", "2026-01-01 00:00"],
    ids=["overlapping", "no-overlap"],
)
@pytest.mark.parametrize("old_price, kept", [(0.0006, False), (0.11, True)])
def test_intraday_keeps_only_the_same_coin(
    tmp_path: Path, stored_start: str, old_price: float, kept: bool
) -> None:
    stored = _bars(stored_start, 50, old_price, "h")
    path = _store(tmp_path, "60m", stored)
    # Legacy dated files must not bring the old coin back.
    legacy = _store(tmp_path, "60m", stored.head(5), "ARB-USD_2026-01-01")
    fresh = _bars("2026-12-21 00:00", 60, 0.095, "h")
    with patch("src.fetcher.fetch_history", return_value=fresh) as fetch:
        ok, _ = update_ticker_snapshot("ARB-USD", "crypto", "60m", tmp_path, source=SOURCE)
    assert ok
    fetch.assert_called_once_with("ARB11841-USD", "60m", period="60d")
    assert not legacy.exists()
    out = _read(path)
    expected = fresh.index.union(stored.index) if kept else fresh.index
    assert list(out.index) == list(expected)
    assert (old_price in set(out["Close"])) is kept


def test_intraday_without_source_still_merges_any_price(tmp_path: Path) -> None:
    path = _store(tmp_path, "60m", _bars("2026-01-01", 5, 0.0006, "h"))
    with patch("src.fetcher.fetch_history", return_value=_bars("2026-12-21", 5, 0.095, "h")):
        ok, _ = update_ticker_snapshot("ARB-USD", "crypto", "60m", tmp_path)
    assert ok
    assert len(_read(path)) == 10


# --- pipeline ---------------------------------------------------------------


@pytest.mark.parametrize("workers", [1, 2])
def test_pipeline_saves_under_the_ticker_name(tmp_path: Path, workers: int) -> None:
    config = tmp_path / "tickers.yaml"
    config.write_text("crypto:\n  - ARB-USD\n  - BTC-USD\n", encoding="utf-8")
    (tmp_path / YAHOO_SYMBOLS_NAME).write_text(
        "ARB-USD:\n  yahoo: ARB11841-USD\n", encoding="utf-8"
    )
    data = tmp_path / "data"
    with patch("src.fetcher.fetch_history", return_value=_bars("2026-11-01", 30, 1.0)) as fetch:
        summary = run_pipeline(
            config, data, intervals=["1d", "5m"], sleep_seconds=0, workers=workers
        )
    assert summary["success"] == 4
    assert {call.args[0] for call in fetch.call_args_list} == {"ARB11841-USD", "BTC-USD"}
    for interval in ("1d", "5m"):
        names = {p.name for p in (data / "crypto" / interval).iterdir()}
        assert names == {f"{_safe_ticker_filename(t)}.csv" for t in ("ARB-USD", "BTC-USD")}
