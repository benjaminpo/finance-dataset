"""Unit tests for src.profiles and scripts.update_profiles."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import pytest
from yfinance import EquityQuery
from yfinance.exceptions import YFRateLimitError

from scripts.update_profiles import main
from src import profiles as mod
from src.fetcher import load_tickers
from src.profiles import (
    PROFILES_NAME,
    exchanges_for,
    fetch_profile,
    industries_by_sector,
    load_profiles,
    save_profiles,
    screen_industry,
    screen_profiles,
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


def _nothing(exchanges: list[str], industry: str) -> list[str]:
    return []


def _update(config: Path, data: Path, fetch, screen=_nothing, **kwargs):
    return update_profiles(
        config,
        data,
        fetch=fetch,
        screen=screen,
        sleep_seconds=0,
        retry_seconds=0,
        workers=1,
        **kwargs,
    )


@pytest.fixture(autouse=True)
def _no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*args, **kwargs):
        raise AssertionError("test must not call Yahoo")

    monkeypatch.setattr(mod.yf, "screen", refuse)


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
    assert counts == {
        "screened": 0,
        "unread_industries": 0,
        "updated": 2,
        "failed": 0,
        "skipped": 0,
        "total": 2,
        "missing": 0,
    }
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
        screen=_nothing,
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


def test_every_configured_stock_suffix_has_an_exchange() -> None:
    config = Path(__file__).resolve().parents[1] / "config" / "tickers.yaml"
    for asset_class, symbols in load_tickers(config).items():
        if not asset_class.startswith("stocks_"):
            continue
        suffixes = {s.rpartition(".")[2] if "." in s else "" for s in symbols}
        assert suffixes <= mod.EXCHANGES.keys(), asset_class
    valid = {c for codes in EquityQuery("eq", ["region", "us"]).valid_values["exchange"].values() for c in codes}
    assert {c for codes in mod.EXCHANGES.values() for c in codes} <= valid


def test_exchanges_for_ignores_unknown_suffix() -> None:
    assert exchanges_for(["005930.KS", "035720.KQ", "X.ZZZ"]) == ["KOE", "KSC"]
    assert "NMS" in exchanges_for(["AAPL"])


def test_screen_industry_reads_every_page(monkeypatch: pytest.MonkeyPatch) -> None:
    names = [f"S{i}" for i in range(5)]
    offsets: list[int] = []

    def screen(query, *, offset, size, **kwargs):
        offsets.append(offset)
        return {"total": 5, "quotes": [{"symbol": s} for s in names[offset : offset + 2]]}

    monkeypatch.setattr(mod.yf, "screen", screen)
    assert screen_industry(["NMS"], "Semiconductors") == names
    assert offsets == [0, 2, 4]


def test_screen_industry_stops_on_an_empty_page(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mod.yf, "screen", lambda *a, **k: {"total": 9, "quotes": []})
    assert screen_industry(["NMS"], "Semiconductors") == []


def test_screen_profiles_maps_sector_and_matches_profile_page_names() -> None:
    listed = {"Banks—Regional": ["A", "OTHER"], "Semiconductors": ["B"]}
    found, unread = screen_profiles(
        ["A", "B", "C"], screen=lambda ex, name: listed.get(name, []), sleep_seconds=0
    )
    assert unread == 0
    assert found == {
        "A": ("Financial Services", "Banks - Regional"),
        "B": ("Technology", "Semiconductors"),
    }


def test_screen_profiles_retries_a_failed_industry() -> None:
    failed: list[str] = []

    def screen(exchanges: list[str], industry: str) -> list[str]:
        if industry == "Semiconductors":
            if not failed:
                failed.append(industry)
                raise TimeoutError("slow")
            return ["A"]
        return []

    found, unread = screen_profiles(["A"], screen=screen, sleep_seconds=0, retry_seconds=0)
    assert (found, unread) == ({"A": ("Technology", "Semiconductors")}, 0)


def test_update_stops_and_skips_lookups_when_screener_is_refused(tmp_path: Path) -> None:
    data = tmp_path / "data"
    save_profiles({"A": _row("A")}, data / PROFILES_NAME)
    calls: list[str] = []

    def screen(exchanges: list[str], industry: str) -> list[str]:
        calls.append(industry)
        raise YFRateLimitError()

    def fetch(symbol: str) -> tuple[str, str]:
        raise AssertionError("must not look up single tickers")

    counts = _update(_config(tmp_path, "A", "B"), data, fetch, screen)
    assert len(calls) == mod.SCREEN_ATTEMPTS * mod.MAX_INDUSTRY_FAILURES
    assert counts["unread_industries"] == sum(map(len, industries_by_sector().values()))
    assert (counts["failed"], counts["missing"]) == (0, 1)
    assert load_profiles(data / PROFILES_NAME) == {"A": _row("A")}


def test_update_only_looks_up_what_the_screener_left_out(tmp_path: Path) -> None:
    data = tmp_path / "data"
    save_profiles({"A": _row("A")}, data / PROFILES_NAME)
    calls: list[str] = []

    def fetch(symbol: str) -> tuple[str, str]:
        calls.append(symbol)
        return "", ""

    counts = _update(
        _config(tmp_path, "A", "ETF"),
        data,
        fetch,
        lambda ex, name: ["A"] if name == "Gold" else [],
    )
    assert calls == ["ETF"]
    assert (counts["screened"], counts["updated"], counts["missing"]) == (1, 1, 0)
    row = load_profiles(data / PROFILES_NAME)["A"]
    assert (row["Sector"], row["Industry"]) == ("Basic Materials", "Gold")
    assert row["UpdatedAt"] > OLD


def test_unknown_tickers_do_not_end_the_run(tmp_path: Path) -> None:
    def fetch(symbol: str) -> tuple[str, str]:
        raise LookupError("no profile returned")

    config = _config(tmp_path, *(f"S{i}" for i in range(80)))
    counts = _update(config, tmp_path / "data", fetch)
    assert (counts["failed"], counts["skipped"]) == (80, 0)


def test_main_warns_on_github_when_incomplete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    args = ["--config", str(_config(tmp_path, "TSLA")), "--data-dir", str(tmp_path), "--sleep", "0"]
    refused = {
        "screened": 0,
        "unread_industries": 145,
        "updated": 0,
        "failed": 0,
        "skipped": 0,
        "total": 0,
        "missing": 1,
    }
    with patch("scripts.update_profiles.update_profiles", return_value=refused):
        monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
        assert main(args) == 2
        assert "::warning" not in capsys.readouterr().out
        monkeypatch.setenv("GITHUB_ACTIONS", "true")
        assert main(args) == 2
        assert "::warning title=Profiles incomplete (all)::1 ticker(s)" in capsys.readouterr().out


def test_main(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(mod, "screen_industry", _nothing)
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
