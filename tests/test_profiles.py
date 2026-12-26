"""Unit tests for src.profiles and scripts.update_profiles."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import pytest
from yfinance.exceptions import YFRateLimitError

from scripts.update_profiles import main
from src import profiles as mod
from src.profiles import (
    PROFILES_NAME,
    fetch_profile,
    load_profiles,
    save_profiles,
    select_symbols,
    update_profiles,
)

NOW = datetime(2026, 12, 26, tzinfo=timezone.utc)
OLD = "2020-01-01T00:00:00Z"
FRESH = "2999-01-01T00:00:00Z"


def _row(symbol: str, updated: str = OLD, sector: str = "Tech", industry: str = "Chips"):
    return {
        "Symbol": symbol,
        "AssetClass": "stocks_us",
        "Sector": sector,
        "Industry": industry,
        "UpdatedAt": updated,
    }


def _config(tmp_path: Path, *symbols: str) -> Path:
    path = tmp_path / "tickers.yaml"
    lines = "".join(f'  - "{s}"\n' for s in symbols)
    path.write_text(f"stocks_us:\n{lines}crypto:\n  - BTC-USD\n", encoding="utf-8")
    return path


def _update(config: Path, data: Path, fetch, **kwargs):
    return update_profiles(config, data, fetch=fetch, sleep_seconds=0, workers=1, **kwargs)


def test_round_trip_keeps_na_ticker(tmp_path: Path) -> None:
    path = tmp_path / PROFILES_NAME
    assert load_profiles(path) == {}
    rows = {"NA": _row("NA", sector="", industry=""), "AAPL": _row("AAPL")}
    save_profiles(rows, path)
    assert load_profiles(path) == rows
    assert path.read_text(encoding="utf-8").splitlines()[1].startswith("AAPL,")
    assert [p.name for p in tmp_path.iterdir()] == [PROFILES_NAME]


@pytest.mark.parametrize(
    ("info", "expected"),
    [
        (
            {"quoteType": "EQUITY", "sector": "Consumer Cyclical", "industry": "Auto Manufacturers"},
            ("Consumer Cyclical", "Auto Manufacturers"),
        ),
        ({"quoteType": "ETF"}, ("", "")),
    ],
)
def test_fetch_profile(info: dict, expected: tuple[str, str]) -> None:
    with patch.object(mod.yf, "Ticker") as ticker:
        ticker.return_value.info = info
        assert fetch_profile("X") == expected


def test_fetch_profile_unknown_ticker_is_a_failure() -> None:
    with patch.object(mod.yf, "Ticker") as ticker:
        ticker.return_value.info = {"trailingPegRatio": None}
        with pytest.raises(LookupError):
            fetch_profile("NOPE")


def test_select_symbols_limits_and_skips_fresh() -> None:
    known = {"OLD1": _row("OLD1"), "OLD2": _row("OLD2"), "OK": _row("OK", FRESH)}
    symbols = ["N1", "N2", "N3", *known]
    new, due = select_symbols(symbols, known, now=NOW)
    assert (sorted(new), sorted(due)) == (["N1", "N2", "N3"], ["OLD1", "OLD2"])
    new, due = select_symbols(symbols, known, now=NOW, max_new=2, max_refresh=1)
    assert (len(new), len(due)) == (2, 1)


def test_select_symbols_varies_by_day() -> None:
    symbols = [f"S{i}" for i in range(100)]
    picks = {
        tuple(select_symbols(symbols, {}, now=NOW.replace(day=d), max_new=5)[0])
        for d in range(1, 6)
    }
    assert len(picks) > 1


def test_update_is_incremental_and_stocks_only(tmp_path: Path) -> None:
    config = _config(tmp_path, "TSLA", "AAPL")
    data = tmp_path / "data"
    calls: list[str] = []

    def fetch(symbol: str) -> tuple[str, str]:
        calls.append(symbol)
        return "Sector", "Industry"

    counts = _update(config, data, fetch)
    assert counts == {"updated": 2, "failed": 0, "skipped": 0, "total": 2, "missing": 0}
    assert sorted(calls) == ["AAPL", "TSLA"]
    calls.clear()
    assert _update(config, data, fetch)["updated"] == 0
    assert calls == []


def test_update_keeps_rows_on_failure_blank_and_delisting(tmp_path: Path) -> None:
    data = tmp_path / "data"
    path = data / PROFILES_NAME
    save_profiles({s: _row(s) for s in ("FAIL", "BLANK", "GONE")}, path)

    def fetch(symbol: str) -> tuple[str, str]:
        if symbol == "BLANK":
            return "", ""
        raise LookupError("no profile returned")

    counts = _update(_config(tmp_path, "FAIL", "BLANK", "NEWBAD"), data, fetch)
    assert (counts["updated"], counts["failed"], counts["missing"]) == (1, 2, 1)
    rows = load_profiles(path)
    assert rows["FAIL"] == _row("FAIL")
    assert rows["GONE"] == _row("GONE")
    assert rows["BLANK"]["Sector"] == "Tech"
    assert rows["BLANK"]["UpdatedAt"] > OLD
    assert "NEWBAD" not in rows


def test_update_stops_when_rate_limited(tmp_path: Path) -> None:
    calls: list[str] = []

    def fetch(symbol: str) -> tuple[str, str]:
        calls.append(symbol)
        raise YFRateLimitError()

    # A pause lets the main thread see each failure before the next request.
    counts = update_profiles(
        _config(tmp_path, *(f"S{i}" for i in range(60))),
        tmp_path / "data",
        fetch=fetch,
        sleep_seconds=0.01,
        workers=1,
    )
    assert counts["skipped"] > 0
    assert counts["failed"] == len(calls) < 60
    assert not (tmp_path / "data" / PROFILES_NAME).exists()


def test_update_checkpoints(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mod, "CHECKPOINT_EVERY", 1)
    with patch.object(mod, "save_profiles", wraps=save_profiles) as save:
        _update(_config(tmp_path, "A", "B"), tmp_path / "data", lambda s: ("x", "y"))
    assert save.call_count == 3


def test_main(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    data = tmp_path / "data"
    args = ["--config", str(_config(tmp_path, "TSLA")), "--data-dir", str(data), "--sleep", "0"]
    with patch.object(mod, "fetch_profile", side_effect=LookupError("down")):
        assert main(args) == 2
    with patch.object(mod, "fetch_profile", return_value=("a", "b")):
        assert main(args) == 0
    assert "updated=1" in capsys.readouterr().out
    assert main(["--config", str(tmp_path / "nope.yaml")]) == 1


def test_main_leaves_malformed_file_alone(tmp_path: Path) -> None:
    path = tmp_path / "data" / PROFILES_NAME
    path.parent.mkdir()
    path.write_text("bad\n1\n", encoding="utf-8")
    config = _config(tmp_path, "TSLA")
    assert main(["--config", str(config), "--data-dir", str(path.parent)]) == 1
    assert path.read_text(encoding="utf-8") == "bad\n1\n"
