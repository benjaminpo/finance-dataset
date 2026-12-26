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

    @property
    def asset_classes(self) -> tuple[str, ...]:
        return tuple(self.coverage)


BASE_MARKET = "us"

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
    Market("crypto", "Crypto", {"crypto": "BTC, ETH, SOL, …"}, "-crypto"),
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
