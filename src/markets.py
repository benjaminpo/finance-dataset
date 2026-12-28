"""Markets: each one is published as its own daily and intraday Kaggle dataset."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Market:
    """A group of asset classes that share one dataset per slice."""

    key: str
    label: str
    # Asset class directory → coverage text for the Kaggle description.
    coverage: dict[str, str]
    # Appended to the base slug. The US keeps the original, unsuffixed slugs so
    # existing links, votes and notebooks still resolve.
    suffix: str
    # Slices that have a dataset for this market.
    slices: tuple[str, ...] = ("daily", "intraday")
    # Extra Markdown section for the intraday dataset's Kaggle description.
    intraday_notes: str = ""

    @property
    def asset_classes(self) -> tuple[str, ...]:
        return tuple(self.coverage)


BASE_MARKET = "us"

_CRYPTO_INTRADAY_NOTES = """## Older history (not from Yahoo Finance)

The `1m/` and `60m/` files of BTC-USD, ETH-USD, LTC-USD, XRP-USD and BCH-USD also hold older bars from the Bitstamp exchange:

- **Rows:** `60m` from 2018-05-15 to 2026-07-30, and `1m` from 2017 to 2022-02-04. All later bars come from Yahoo Finance.
- **Source:** [crypto-historical-price](https://www.kaggle.com/datasets/benjaminpo/crypto-historical-price) up to February 2022, \
then Bitstamp's public API. These are trades on a single exchange, so prices differ slightly from Yahoo's.
- **Volume:** that exchange's volume in US dollars. Do not compare it with the volume of later bars.
- **Gaps:** `60m` has none. `1m` has no bars between February 2022 and September 2026. It also lacks 2020-11-23 to 2020-12-20 for all five, \
January to June 2020 for BTC-USD, and most of the period for BCH-USD.
- **Corrections:** in `60m`, swapped volume columns were put right, and BCH-USD from 2018-11-19 to 2018-12-06 was rebuilt from `1m` bars.

## Gaps in 2026

Refreshes failed for part of October and November 2026, and Yahoo no longer serves those bars. Coins stored since before then lack \
2026-10-14 to 2026-10-17 in `5m`, `15m`, `30m` and `90m`, 2026-10-14 to 2026-11-15 in `2m`, and 2026-09-29 to 2026-10-07 and \
2026-10-14 to 2026-11-28 in `1m`."""

_MARKETS = (
    Market(
        "us",
        "US Stocks",
        {"stocks_us": "NASDAQ listings, S&P 500/400/600, Dow Jones, Russell 2000"},
        "",
    ),
    Market("kr", "Korean Stocks", {"stocks_kr": "KOSPI + KOSDAQ (`.KS` / `.KQ`)"}, "-kr"),
    Market("jp", "Japanese Stocks", {"stocks_jp": "Tokyo Stock Exchange (`.T`)"}, "-jp"),
    Market("cn", "Chinese Stocks", {"stocks_cn": "Shanghai + Shenzhen (`.SS` / `.SZ`)"}, "-cn"),
    Market("in", "Indian Stocks", {"stocks_in": "NSE equities (`.NS`)"}, "-in"),
    Market("tw", "Taiwanese Stocks", {"stocks_tw": "TWSE listed (`.TW`)"}, "-tw"),
    Market("ca", "Canadian Stocks", {"stocks_ca": "TSX + TSX Venture (`.TO` / `.V`)"}, "-ca"),
    Market("au", "Australian Stocks", {"stocks_au": "ASX listed (`.AX`)"}, "-au"),
    Market(
        "eu",
        "European Stocks",
        {"stocks_eu": "STOXX / DAX / CAC / FTSE / AEX / IBEX / …"},
        "-eu",
    ),
    Market("hk", "Hong Kong Stocks", {"stocks_hk": "Hang Seng Index (`.HK`)"}, "-hk"),
    Market(
        "crypto",
        "Crypto",
        {"crypto": "BTC, ETH, SOL, …"},
        "-crypto",
        intraday_notes=_CRYPTO_INTRADAY_NOTES,
    ),
    Market("fx", "FX", {"currencies": "Major FX pairs"}, "-fx"),
    Market("indices", "Global Indices", {"indices": "Major global equity indices"}, "-indices"),
    Market(
        "rates",
        "US Treasury Yields",
        {"rates": "US Treasury yield proxies (`^IRX` … `^TYX`)"},
        "-rates",
        # No intraday shard fetches these.
        slices=("daily",),
    ),
    Market("futures", "Futures", {"futures": "e.g. `CL=F`, `ES=F`"}, "-futures"),
)

MARKETS: dict[str, Market] = {market.key: market for market in _MARKETS}


def markets_for_slice(name: str) -> list[Market]:
    return [market for market in MARKETS.values() if name in market.slices]


def get_market(key: str) -> Market:
    try:
        return MARKETS[key.strip().lower()]
    except KeyError as exc:
        raise ValueError(
            f"Unknown market {key!r}; expected one of: {', '.join(MARKETS)}"
        ) from exc
