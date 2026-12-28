"""Tests for the Bitstamp backfill of older crypto bars."""

from __future__ import annotations

import io
import json
import urllib.error
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from scripts import backfill_crypto_history as backfill
from src.fetcher import _read_ohlcv_csv, _write_ohlcv_csv

END = backfill.YAHOO_START["60m"]
HOUR = 3600


def _stored(data_dir: Path, times: list[pd.Timestamp]) -> Path:
    path = data_dir / "crypto" / "60m" / "BTC-USD.csv"
    path.parent.mkdir(parents=True)
    frame = pd.DataFrame(
        {c: 1.0 for c in ("Open", "High", "Low", "Close", "Adj Close")} | {"Volume": 7},
        index=pd.DatetimeIndex(times, name="Datetime"),
    )
    _write_ohlcv_csv(frame, path)
    return path


def _bar(second: int) -> dict:
    return {
        "timestamp": str(second), "open": "10", "high": "12", "low": "9",
        "close": "11", "volume": "2.5",
    }


def _fake_fetch(ticker: str, step: int, start: int, limit: int) -> list[dict]:
    # One extra bar on each side, which must be ignored.
    return [_bar(start + i * step) for i in range(-1, limit + 1)]


def test_fills_only_the_gap_before_yahoo(tmp_path: Path) -> None:
    hours = pd.Timedelta(hours=1)
    # 2,500 missing bars need three requests; the gap after END is Yahoo's.
    stored = [END - 2501 * hours, END, END + 5 * hours]
    path = _stored(tmp_path, stored)

    assert backfill.backfill_file(tmp_path, "BTC-USD", "60m", fetch=_fake_fetch) == (2500, 0)

    result = _read_ohlcv_csv(path)
    assert len(result) == 2503
    assert result.index.is_monotonic_increasing and result.index.is_unique
    assert (result.loc[stored, "Close"] == 1.0).all()
    filled = result.loc[END - hours]
    assert (filled["Open"], filled["Adj Close"], filled["Volume"]) == (10, 11, 28)
    assert backfill.backfill_file(tmp_path, "BTC-USD", "60m", fetch=_fake_fetch) == (0, 0)


def test_reports_bars_the_exchange_does_not_have(tmp_path: Path) -> None:
    _stored(tmp_path, [END - pd.Timedelta(hours=4), END])
    first = int(END.timestamp()) - 3 * HOUR

    result = backfill.backfill_file(
        tmp_path, "BTC-USD", "60m", fetch=lambda *_: [_bar(first)]
    )

    assert result == (1, 2)


def test_dry_run_changes_nothing(tmp_path: Path, capsys) -> None:
    path = _stored(tmp_path, [END - pd.Timedelta(hours=4), END])
    before = path.read_bytes()

    argv = ["--data-dir", str(tmp_path), "--ticker", "BTC-USD", "--dry-run"]
    assert backfill.main(argv) == 0

    assert "still missing 3" in capsys.readouterr().out
    assert path.read_bytes() == before


def test_missing_file_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        backfill.backfill_file(tmp_path, "BTC-USD", "60m", fetch=_fake_fetch)


def test_fetch_retries_only_temporary_errors() -> None:
    def error(code: int) -> urllib.error.HTTPError:
        return urllib.error.HTTPError("u", code, "x", None, None)

    body = io.BytesIO(json.dumps({"data": {"ohlc": [_bar(0)]}}).encode())
    with (
        patch.object(backfill.time, "sleep"),
        patch("urllib.request.urlopen", side_effect=[error(429), body]) as urlopen,
    ):
        assert backfill.fetch_bars("BTC-USD", HOUR, 0, 1) == [_bar(0)]
        assert "/btcusd/" in urlopen.call_args.args[0]
        urlopen.side_effect = [error(404)]
        with pytest.raises(urllib.error.HTTPError):
            backfill.fetch_bars("BTC-USD", HOUR, 0, 1)
