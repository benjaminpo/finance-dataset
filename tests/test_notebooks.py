"""The demo notebooks must keep covering every published dataset."""

from __future__ import annotations

import json
from pathlib import Path

from src.markets import MARKETS

ROOT = Path(__file__).resolve().parents[1] / "notebooks"
DEMO = ROOT / "kaggle-returns-demo" / "finance-dataset-usage-demo.ipynb"
QUICKSTART = ROOT / "quickstart" / "quickstart-using-the-global-markets-ohlcv-dataset.ipynb"


def _all_datasets() -> set[str]:
    bases = {"daily": "benjaminpo/finance-dataset", "intraday": "benjaminpo/finance-dataset-intraday"}
    return {bases[name] + m.suffix for m in MARKETS.values() for name in m.slices}


def test_kernel_attaches_every_dataset() -> None:
    meta = json.loads((DEMO.parent / "kernel-metadata.json").read_text(encoding="utf-8"))
    assert sorted(meta["dataset_sources"]) == sorted(_all_datasets())


def test_notebook_covers_every_asset_class_and_links_every_dataset() -> None:
    cells = json.loads(DEMO.read_text(encoding="utf-8"))["cells"]
    source = "\n".join("".join(cell["source"]) for cell in cells)
    for market in MARKETS.values():
        for asset_class in market.asset_classes:
            assert f'("{asset_class}", ' in source
    for handle in _all_datasets():
        assert f"kaggle.com/datasets/{handle})" in source


def test_notebook_copies_match() -> None:
    assert DEMO.read_text(encoding="utf-8") == QUICKSTART.read_text(encoding="utf-8")
