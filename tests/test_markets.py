"""Unit tests for src.markets and everything that must agree with it."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from scripts.kaggle_util import SLICES, get_slice, resolve_cli_slice
from scripts.publish_kaggle import load_metadata
from scripts.run_intraday_shards import DEFAULT_SHARDS, load_shards, run_shards, shards_for_market
from src.listings import refresh_listings
from src.main import main
from src.markets import MARKETS, get_market, markets_for_slice
from src.profiles import update_profiles

ROOT = Path(__file__).resolve().parents[1]


def test_every_configured_asset_class_has_exactly_one_market() -> None:
    classes = [name for market in MARKETS.values() for name in market.asset_classes]
    assert len(classes) == len(set(classes))
    for config in ("tickers.yaml", "tickers_intraday.yaml"):
        raw = yaml.safe_load((ROOT / "config" / config).read_text(encoding="utf-8"))
        assert set(raw) - {"listings"} == set(classes)


@pytest.mark.parametrize("name", ["daily", "intraday"])
def test_workflow_matrix_covers_every_market(name: str) -> None:
    path = ROOT / ".github" / "workflows" / f"data_fetch_{name}.yml"
    (job,) = yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"].values()
    assert sorted(job["strategy"]["matrix"]["market"]) == sorted(
        market.key for market in markets_for_slice(name)
    )
    assert "--optional" not in str(job)


def test_every_shard_runs_in_exactly_one_market() -> None:
    shards = load_shards(DEFAULT_SHARDS)
    selected = [s["id"] for m in markets_for_slice("intraday") for s in shards_for_market(shards, m.key)]
    assert sorted(selected) == sorted(s["id"] for s in shards)


def test_shards_for_market_rejects_bad_plans() -> None:
    with pytest.raises(ValueError, match="mixes"):
        shards_for_market([{"id": "x", "asset_classes": ["crypto", "futures"]}], "crypto")
    with pytest.raises(ValueError, match="No shards"):
        shards_for_market([{"id": "x", "asset_classes": ["futures"]}], "crypto")


def test_handles() -> None:
    assert get_slice("daily", "us").handle == "benjaminpo/finance-dataset"
    assert get_slice("intraday", "us").handle == "benjaminpo/finance-dataset-intraday"
    assert get_slice("daily", "kr").handle == "benjaminpo/finance-dataset-kr"
    assert get_slice("intraday", "fx").handle == "benjaminpo/finance-dataset-intraday-fx"
    handles = [get_slice(s, m.key).handle for s in SLICES for m in markets_for_slice(s)]
    assert len(handles) == len(set(handles)) == 29


def test_rates_is_daily_only() -> None:
    target = get_slice("daily", "rates")
    assert target.handle == "benjaminpo/finance-dataset-rates"
    assert target.asset_classes == ("rates",)
    meta = load_metadata(ROOT / target.metadata, target.handle, "rates")
    row = next(r for r in meta["description"].splitlines() if r.startswith("| **US Treasury Yields**"))
    assert row.endswith("| — |")
    assert "finance-dataset-intraday-rates" not in meta["description"]
    with pytest.raises(ValueError, match="no intraday dataset"):
        get_slice("intraday", "rates")


def test_unknown_market() -> None:
    with pytest.raises(ValueError, match="Unknown market"):
        get_market("mars")


def test_slice_and_market_must_be_combined() -> None:
    assert resolve_cli_slice(None, None) is None
    for args in (("daily", None), (None, "us")):
        with pytest.raises(ValueError, match="together"):
            resolve_cli_slice(*args)


@pytest.mark.parametrize(
    ("name", "market"),
    [(s, m) for s in SLICES for m in (None, *(x.key for x in markets_for_slice(s)))],
)
def test_metadata_is_rendered_within_kaggle_limits(name: str, market: str | None) -> None:
    target = get_slice(name, market)
    meta = load_metadata(ROOT / target.metadata, target.handle, market)
    assert "{{" not in str(meta)
    assert meta["id"] == target.handle
    assert 6 <= len(meta["title"]) <= 50
    assert 20 <= len(meta["subtitle"]) <= 80


@pytest.mark.parametrize("name", list(SLICES))
def test_description_table_links_every_dataset(name: str) -> None:
    target = get_slice(name, "us")
    description = load_metadata(ROOT / target.metadata, target.handle, "us")["description"]
    for slice_name in SLICES:
        for market in markets_for_slice(slice_name):
            handle = get_slice(slice_name, market.key).handle
            assert description.count(f"(https://www.kaggle.com/datasets/{handle})") == 1


def test_main_market_limits_fetch_and_listings(tmp_path: Path) -> None:
    config = tmp_path / "tickers.yaml"
    config.write_text("crypto:\n  - BTC-USD\n", encoding="utf-8")
    summary = {"success": 1, "failed": 0, "skipped": 0, "failure_rate": 0.0}
    listings = {"checked": 0, "updated": 0, "failed": 0}
    with (
        patch("src.main.refresh_listings", return_value=listings) as refresh,
        patch("src.main.run_pipeline", return_value=summary) as pipeline,
    ):
        args = ["--config", str(config), "--data-dir", str(tmp_path / "data")]
        assert main([*args, "--market", "rates"]) == 0
    assert refresh.call_args.kwargs["asset_classes"] == ("rates",)
    assert pipeline.call_args.kwargs["asset_classes"] == ("rates",)


def test_run_shards_market_runs_only_its_shards(tmp_path: Path) -> None:
    summary = {"success": 1, "failed": 0, "skipped": 0, "failure_rate": 0.0}
    listings = {"checked": 0, "updated": 0, "failed": 0}
    with (
        patch("scripts.run_intraday_shards.refresh_listings", return_value=listings) as refresh,
        patch("scripts.run_intraday_shards.run_pipeline", return_value=summary) as pipeline,
    ):
        run_shards(data_dir=tmp_path / "data", market="kr")
    assert refresh.call_args.kwargs["asset_classes"] == ("stocks_kr",)
    assert [c.kwargs["asset_classes"] for c in pipeline.call_args_list] == [["stocks_kr"]] * 3


def test_refresh_listings_skips_other_markets(tmp_path: Path) -> None:
    config = tmp_path / "tickers.yaml"
    config.write_text(
        "listings:\n"
        "  stocks_us:\n    - {path: us.csv, url: 'https://example.test/us'}\n"
        "  stocks_kr:\n    - {path: kr.csv, url: 'https://example.test/kr'}\n",
        encoding="utf-8",
    )
    with patch("src.listings._write_if_changed", return_value=False), patch(
        "src.listings.download_bytes", return_value=b"Symbol\nA\n"
    ) as download:
        assert refresh_listings(config, asset_classes=("stocks_kr",))["checked"] == 1
    assert "kr" in str(download.call_args)


def test_update_profiles_only_looks_up_its_market(tmp_path: Path) -> None:
    config = tmp_path / "tickers.yaml"
    config.write_text("stocks_us:\n  - TSLA\nstocks_kr:\n  - 005930.KS\n", encoding="utf-8")
    calls: list[str] = []

    def fetch(symbol: str) -> tuple[str, str]:
        calls.append(symbol)
        return "S", "I"

    screened: set[tuple[str, ...]] = set()

    def screen(exchanges: list[str], industry: str) -> list[str]:
        screened.add(tuple(exchanges))
        return []

    update_profiles(
        config,
        tmp_path,
        asset_classes=("stocks_kr",),
        fetch=fetch,
        screen=screen,
        sleep_seconds=0,
        workers=1,
    )
    assert calls == ["005930.KS"]
    assert screened == {("KSC",)}
