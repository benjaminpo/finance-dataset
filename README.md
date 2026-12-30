# Finance Dataset Pipeline

Automated pipeline that pulls historical and intradaily market data from [Yahoo Finance](https://finance.yahoo.com/) via `[yfinance](https://github.com/ranaroussi/yfinance)` and writes partitioned CSV files under `data/`. GitHub Actions run on a **split schedule** (daily and intradaily), with one job per market, publish **one daily and one intraday Kaggle dataset per market** ([list](#kaggle-publish)), and commit listing CSV updates (not the bulk price files) back to this repository.

## Asset classes


| Config key   | Examples                                       | Path prefix        |
| ------------ | ---------------------------------------------- | ------------------ |
| `stocks_us`  | NASDAQ + DJIA + S&P 500/400/600 + Russell 2000 | `data/stocks_us/`  |
| `stocks_kr`  | KOSPI + KOSDAQ (`.KS` / `.KQ`)                 | `data/stocks_kr/`  |
| `stocks_jp`  | Tokyo Stock Exchange (`.T`)                    | `data/stocks_jp/`  |
| `stocks_eu`  | STOXX/DAX/CAC/FTSE/AEX/IBEX/…                  | `data/stocks_eu/`  |
| `stocks_hk`  | Hang Seng Index (`.HK`)                        | `data/stocks_hk/`  |
| `stocks_tw`  | TWSE listed (`.TW`)                            | `data/stocks_tw/`  |
| `stocks_ca`  | TSX + TSXV (`.TO` / `.V`)                      | `data/stocks_ca/`  |
| `stocks_au`  | ASX listed (`.AX`)                             | `data/stocks_au/`  |
| `stocks_in`  | NSE equities (`.NS`)                           | `data/stocks_in/`  |
| `stocks_cn`  | Shanghai + Shenzhen (`.SS` / `.SZ`)            | `data/stocks_cn/`  |
| `indices`    | ^GSPC, ^RUT, ^STOXX50E, ^KS11, ^GSPTSE, …      | `data/indices/`    |
| `rates`      | ^IRX, ^FVX, ^TNX, ^TYX                         | `data/rates/`      |
| `futures`    | CL=F, ES=F                                     | `data/futures/`    |
| `crypto`     | BTC-USD, ETH-USD, SOL-USD, …                   | `data/crypto/`     |
| `currencies` | EURUSD=X, GBPUSD=X, KRW=X, …                   | `data/currencies/` |


Edit the lists in `[config/tickers.yaml](config/tickers.yaml)` to add or remove symbols.

**US stocks** are loaded as the union of Symbol columns from:

- `[config/listings/nasdaq-listed-symbols.csv](config/listings/nasdaq-listed-symbols.csv)` ([source](https://raw.githubusercontent.com/datasets/nasdaq-listings/master/data/nasdaq-listed-symbols.csv))
- `[config/listings/sp500-constituents.csv](config/listings/sp500-constituents.csv)` ([source](https://raw.githubusercontent.com/datasets/s-and-p-500-companies/master/data/constituents.csv))
- `[config/listings/dowjones-constituents.csv](config/listings/dowjones-constituents.csv)` ([source](https://yfiua.github.io/index-constituents/constituents-dowjones.csv))
- `[config/listings/sp400-constituents.csv](config/listings/sp400-constituents.csv)` ([source](https://raw.githubusercontent.com/major/index-etfs/main/tickers/mdy.txt); S&P MidCap 400 via MDY holdings, `source: plain_tickers`)
- `[config/listings/sp600-constituents.csv](config/listings/sp600-constituents.csv)` ([source](https://raw.githubusercontent.com/major/index-etfs/main/tickers/spsm.txt); S&P SmallCap 600 via SPSM holdings, `source: plain_tickers`)
- `[config/listings/russell2000-constituents.csv](config/listings/russell2000-constituents.csv)` ([source](https://raw.githubusercontent.com/major/index-etfs/main/tickers/iwm.txt); rebuilt each run from the plain IWM ticker list via `source: russell2000`)

Share classes like `BRK.B` are rewritten to Yahoo form (`BRK-B`). NASDAQ rows with `Test Issue = Y` are skipped, as are warrants / rights / units (limited Yahoo history).

Each pipeline run (including the scheduled GitHub Action) refreshes those listings first (remote URL downloads and `source:` builders), compares SHA-256 hashes, and updates the local CSVs when content changed. Listing updates are committed to git; OHLCV under `data/` is uploaded to Kaggle. Use `--skip-listings-refresh` to skip the check, or `--listings-only` to refresh listings without fetching market data.

**Korean stocks** (`stocks_kr`) are rebuilt each run from KOSPI + KOSDAQ via [FinanceDataReader](https://github.com/FinanceData/FinanceDataReader) into `[config/listings/krx-listed-symbols.csv](config/listings/krx-listed-symbols.csv)`, with Yahoo suffixes `.KS` (KOSPI) and `.KQ` (KOSDAQ).

**Japanese stocks** (`stocks_jp`) are rebuilt each run from the Tokyo Stock Exchange via FinanceDataReader into `[config/listings/tse-listed-symbols.csv](config/listings/tse-listed-symbols.csv)`, with Yahoo suffix `.T` (e.g. `7203.T`).

**European stocks** (`stocks_eu`) are rebuilt each run from major European indices (EURO STOXX 50, DAX/MDAX/SDAX/TecDAX, CAC 40/Mid 60, AEX, BEL 20, IBEX 35, FTSE 100, Switzerland 20, OMX Helsinki 25, OMX Stockholm 30) via [pytickersymbols](https://github.com/portfolioplus/pytickersymbols) into `[config/listings/europe-listed-symbols.csv](config/listings/europe-listed-symbols.csv)`.

**Hong Kong stocks** (`stocks_hk`) are loaded from Hang Seng Index constituents:

- `[config/listings/hangseng-constituents.csv](config/listings/hangseng-constituents.csv)` ([source](https://yfiua.github.io/index-constituents/constituents-hsi.csv); Yahoo `.HK` symbols)

**Taiwan stocks** (`stocks_tw`) are rebuilt each run from the TWSE OpenAPI listed-company directory into `[config/listings/twse-listed-symbols.csv](config/listings/twse-listed-symbols.csv)` ([source](https://openapi.twse.com.tw/v1/opendata/t187ap03_L); Yahoo `.TW` suffix via `source: twse`).

**Canadian stocks** (`stocks_ca`) are rebuilt each run from the TMX company directory for the Toronto Stock Exchange and TSX Venture into `[config/listings/tsx-listed-symbols.csv](config/listings/tsx-listed-symbols.csv)` (Yahoo `.TO` / `.V` via `source: tsx`). Common shares, trust units, and single-letter share classes are kept; preferreds, debentures, warrants, notes, USD trading lines, and extra ETF series are dropped.

**Australian stocks** (`stocks_au`) are rebuilt each run from the ASX listed-company directory into `[config/listings/asx-listed-symbols.csv](config/listings/asx-listed-symbols.csv)` ([source](https://asx.api.markitdigital.com/asx-research/1.0/companies/directory/file); Yahoo `.AX` suffix via `source: asx`).

**Indian stocks** (`stocks_in`) are rebuilt each run from the NSE equity master into `[config/listings/nse-listed-symbols.csv](config/listings/nse-listed-symbols.csv)` ([source](https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv); Yahoo `.NS` suffix via `source: nse`). `EQ` and `BE` series are kept.

**Chinese stocks** (`stocks_cn`) are rebuilt each run from Shanghai and Shenzhen via [FinanceDataReader](https://github.com/FinanceData/FinanceDataReader) into `[config/listings/cn-listed-symbols.csv](config/listings/cn-listed-symbols.csv)`, with Yahoo suffixes `.SS` (SSE) and `.SZ` (SZSE).

**Crypto** (`crypto`) names are not unique on Yahoo: a plain symbol can be dead or belong to another coin. [`config/yahoo_symbols.yaml`](config/yahoo_symbols.yaml) maps such a ticker to the right Yahoo symbol. Files keep the plain name, so `APT21794-USD` is saved as `APT-USD.csv`:

| File | Coin | Yahoo symbol | Daily bars from |
| ---- | ---- | ------------ | --------------- |
| `APT-USD` | Aptos | `APT21794-USD` | 2022-10-19 |
| `ARB-USD` | Arbitrum | `ARB11841-USD` | 2023-03-23 |
| `IMX-USD` | Immutable | `IMX10603-USD` | 2021-11-06 |
| `OP-USD` | Optimism | `OP-USD` | 2022-10-06 (another token before) |
| `PEPE-USD` | Pepe | `PEPE24478-USD` | 2023-04-17 |
| `POL-USD` | Polygon (formerly MATIC) | `POL28321-USD` | 2023-10-30 |
| `STX-USD` | Stacks | `STX4847-USD` | 2019-10-29 |
| `SUI-USD` | Sui | `SUI20947-USD` | 2023-05-03 |
| `TON-USD` | Toncoin (Yahoo: Gram) | `GRAM-USD` | 2026-06-12 (no earlier daily history on Yahoo) |
| `UNI-USD` | Uniswap | `UNI7083-USD` | 2020-09-18 |

Rows of two coins are never mixed. For these tickers, each run rebuilds the `1d`/`5d`/`1wk`/`1mo`/`3mo` file from Yahoo's full history instead of merging into it. Intraday history cannot be downloaded again, so stored bars are kept unless their prices are more than 3× away from the new ones; then the file starts again. If Yahoo returns nothing, the existing file stays as it is.

`MATIC-USD` is no longer fetched, because Yahoo dropped it. The published `1d` and `1wk` files stay as an archive of Polygon from 2019-04-28 to 2025-03-24. `MKR-USD` is still the old Maker token, which trades little since Maker became Sky (`SKY33038-USD`, not included).

Before adding a coin, check its name, first date and price on Yahoo.

## Storage layout

```
data/
├── stocks_us/
│   ├── 1d/
│   │   └── AAPL.csv              # cumulative daily bars (incremental)
│   ├── 1wk/
│   │   └── AAPL.csv              # cumulative weekly bars
│   ├── 1m/
│   │   └── AAPL.csv              # cumulative 1-minute bars
│   └── 5m/
│       └── AAPL.csv              # cumulative 5-minute bars
├── crypto/
│   ├── 1d/
│   │   └── BTC-USD.csv
│   └── 1m/
│       └── BTC-USD.csv
├── ...
└── profiles.csv                 # sector and industry per stock ticker
```



### Interval strategy

Supported Yahoo intervals: `1m`, `2m`, `5m`, `15m`, `30m`, `60m`, `90m`, `1d`, `5d`, `1wk`, `1mo`, `3mo`. Yahoo’s `1h` interval is the same bars as `60m`, so it is not stored.

- **Cumulative** (`1d`, `5d`, `1wk`, `1mo`, `3mo`) — One file per ticker. New bars are appended; duplicate timestamps are dropped (last write wins), so re-runs refresh the latest candle safely.
- **Intraday** (`1m`, `2m`, `5m`, `15m`, `30m`, `60m`, `90m`) — Yahoo only returns a rolling window per request (`1m` ≈ 7 days; other intraday ≈ 60 days). One cumulative CSV per ticker (same path shape as daily). Each refresh merges that window into the existing file and **keeps older bars**, so history grows past the Yahoo window across successive runs. Duplicate timestamps are dropped (last write wins). A migrate step also collapses any legacy dated files (`TICKER_YYYY-MM-DD.csv`) into this layout before publish. File counts stay one CSV per ticker×interval; file size grows with accumulated history.

- **Crypto history** — The `1m` and `60m` files of BTC, ETH, LTC, XRP and BCH also hold older bars from the Bitstamp exchange, not Yahoo: `60m` up to 2026-07-30 and `1m` up to February 2022. They come from [crypto-historical-price](https://www.kaggle.com/datasets/benjaminpo/crypto-historical-price) and, after that, from Bitstamp's public API through `scripts/backfill_crypto_history.py` (`--interval 1m` can fill the `1m` files too). Their volume is that exchange's US dollar volume. The fetch keeps them like any other older bar.

CSV index column is `Datetime` (UTC, ISO-8601). Columns: Open, High, Low, Close, Adj Close, Volume (plus Dividends / Stock Splits when present).

### Sector and industry (`profiles.csv`)

`data/profiles.csv` has one row per stock ticker, taken from the same data as Yahoo's profile page:

| Symbol | AssetClass | Sector | Industry | UpdatedAt |
| ------ | ---------- | ------ | -------- | --------- |
| `TSLA` | `stocks_us` | Consumer Cyclical | Auto Manufacturers | 2026-12-26T00:00:00Z |

Only `stocks_*` classes are included, and each daily stock dataset carries the rows for its own market. Sector and industry are blank where Yahoo has none (such as ETFs). `Symbol` is the Yahoo ticker; price file names replace special characters with `_` (`M&M.NS` → `M_M.NS.csv`).

```bash
python scripts/update_profiles.py                # every market
python scripts/update_profiles.py --market kr    # one market
```

| Flag | Default | Description |
| ---- | ------- | ----------- |
| `--max-new` | `300` | Max tickers without a row to look up one by one per run |
| `--max-refresh` | `100` | Max existing rows to look up one by one again per run |
| `--refresh-days` | `30` | Look up rows older than this many days again |
| `--workers` / `--sleep` | `2` / `0.25` | Parallel single lookups / pause after each request |
| `--market` | all | Only look up one market's tickers |
| `--config` / `--data-dir` | `config/tickers.yaml` / `data` | Ticker lists / output root |

Each run asks Yahoo's screener for the stocks of every industry (about 150–200 requests per market), which covers most tickers. The rest, mainly ETFs, are looked up one by one within the limits above, so they take a few runs to fill in. CI does this once per market, before the price fetch: after thousands of price requests Yahoo answers profile lookups with empty results. A failed request keeps the existing row, the run stops early if Yahoo keeps refusing, and an incomplete run shows a warning on the workflow run. Read the file with `pd.read_csv(path, keep_default_na=False)` so a ticker such as `NA` is not parsed as missing.

## Repository layout

```
├── .github/workflows/
│   ├── data_fetch_daily.yml
│   ├── data_fetch_intraday.yml
│   ├── split_kaggle_datasets.yml   # one-time split into per-market datasets
│   └── tests.yml
├── config/
│   ├── tickers.yaml            # full universe (daily/weekly)
│   ├── tickers_intraday.yaml   # full listings (intraday CI)
│   ├── yahoo_symbols.yaml      # tickers whose Yahoo symbol differs
│   ├── intraday_shards.yaml    # shard plan per market for intradaily CI
│   └── kaggle/
│       ├── dataset-metadata.json           # template: daily/weekly Kaggle datasets
│       └── dataset-metadata-intraday.json  # template: intradaily Kaggle datasets
├── notebooks/
│   └── kaggle-returns-demo/    # public Kaggle quickstart (daily + intraday)
│       ├── finance-dataset-usage-demo.ipynb
│       └── kernel-metadata.json
├── data/                 # local OHLCV (gitignored; published to Kaggle)
├── scripts/
│   ├── batch_commit.py          # commit listing CSV updates
│   ├── kaggle_util.py           # Ready polling / pull-state / slice helpers
│   ├── pull_kaggle.py           # download latest Ready Kaggle version into data/
│   ├── publish_kaggle.py        # upload data/ as a Kaggle dataset version
│   ├── run_intraday_shards.py   # run a market's intradaily shards in one job
│   ├── update_profiles.py       # sector / industry → data/profiles.csv
│   └── split_kaggle_datasets.py # one-time split into per-market datasets
├── src/
│   ├── __init__.py
│   ├── fetcher.py      # download + CSV merge logic
│   ├── markets.py      # market → asset classes and Kaggle slug suffix
│   ├── listings.py     # remote and exchange listing refresh
│   ├── main.py         # CLI entry point
│   ├── profiles.py     # sector / industry lookup
│   └── summary.py      # fetch failure-rate report (CI artifact)
├── tests/
├── requirements.txt
├── requirements-dev.txt
├── pyproject.toml
└── README.md
```



## Local setup

Requires **Python 3.11+** (`pytickersymbols` and related deps no longer support 3.10).

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```



### Tests

```bash
pip install -r requirements-dev.txt
pytest
```

Runs the unit suite under `tests/` with coverage on `src/` and `scripts/` (fail under 80%). CI workflow: `[.github/workflows/tests.yml](.github/workflows/tests.yml)`.

### Run the pipeline

```bash
# All intervals (default) — 8 parallel workers; full universe
python src/main.py

# Match CI daily job (full universe, 1d + 1wk + 1mo + 3mo)
python src/main.py --intervals 1d 1wk 1mo 3mo

# Match CI intraday job (full listings; optional shard filters)
python src/main.py --config config/tickers_intraday.yaml \
  --intervals 1m 2m 5m 15m 30m 60m 90m \
  --asset-classes stocks_us --shard-index 0 --shard-count 6

# Faster first backfill: daily only, then resume if interrupted
python src/main.py --intervals 1d --skip-existing

# Custom config / workers / delay
python src/main.py --config config/tickers.yaml --data-dir data --workers 12 --sleep 0.25 -v
```


| Flag                      | Default                | Description                                                                    |
| ------------------------- | ---------------------- | ------------------------------------------------------------------------------ |
| `--config`                | `config/tickers.yaml`  | Ticker lists                                                                   |
| `--data-dir`              | `data`                 | CSV root                                                                       |
| `--intervals`             | all 12 Yahoo intervals | Any of `1m`/`2m`/`5m`/`15m`/`30m`/`60m`/`90m`/`1d`/`5d`/`1wk`/`1mo`/`3mo`      |
| `--workers`               | `8`                    | Parallel Yahoo fetch threads                                                   |
| `--sleep`                 | `0.25`                 | Seconds to pause after each request                                            |
| `--skip-existing`         | off                    | Skip tickers that already have data (resume)                                   |
| `--skip-listings-refresh` | off                    | Skip remote and exchange listing updates                                       |
| `--listings-only`         | off                    | Refresh listings without fetching market data                                  |
| `--asset-classes`         | all in config          | Restrict fetch to named asset classes                                          |
| `--market`                | all                    | Fetch one market and refresh only its listings (not with `--asset-classes`)     |
| `--shard-index`           | `0`                    | Zero-based slice when splitting a class in CI                                  |
| `--shard-count`           | `1`                    | Number of shards (`1` = no split)                                              |
| `--summary-path`          | off                    | Write JSON (+ sibling `.md`) fetch failure report                              |
| `-v`                      | off                    | Debug logging                                                                  |


CI runs one job per market ([`src/markets.py`](src/markets.py)), at most four at a time. **Daily** refreshes `1d`, `1wk`, `1mo`, and `3mo`; **intraday** refreshes `1m`…`90m` and runs that market's symbol shards in order ([`config/intraday_shards.yaml`](config/intraday_shards.yaml)). Each job pulls and publishes only its own dataset, **once** per run, so one market failing does not affect the others. `5d` stays off the schedule and is uploaded only when those files are already present. Prefer `--intervals 1d` for the first local backfill, then publish. Use `--skip-existing` to resume after an interrupt.

Progress is printed per job, e.g. `Fetching AAPL [1d]... Success — 2 new/updated row(s)`.

## GitHub Actions


| Workflow                  | File                                                                       | Schedule                         | Config                                                                          | Intervals              |
| ------------------------- | -------------------------------------------------------------------------- | -------------------------------- | ------------------------------------------------------------------------------- | ---------------------- |
| **Fetch Daily Bars**      | `[data_fetch_daily.yml](.github/workflows/data_fetch_daily.yml)`           | `0 23 * * `* (23:00 UTC daily)   | `tickers.yaml`                                                                  | `1d` `1wk` `1mo` `3mo` |
| **Fetch Intraday Bars**   | `[data_fetch_intraday.yml](.github/workflows/data_fetch_intraday.yml)`     | `15 15,18,21 * * 1-5` (weekdays) | `tickers_intraday.yaml` + `[intraday_shards.yaml](config/intraday_shards.yaml)` | `1m`…`90m`              |
| **Split Kaggle Datasets** | `[split_kaggle_datasets.yml](.github/workflows/split_kaggle_datasets.yml)` | manual (`workflow_dispatch`)     | —                                                                               | one-time split by market |


Fetch workflows also support `workflow_dispatch`. They use **separate** concurrency groups (`finance-dataset-kaggle-daily` / `finance-dataset-kaggle-intraday`) and **separate Kaggle datasets**, so daily and intradaily Ready queues do not block each other. Both stay off until the repository variable `KAGGLE_MARKET_SPLIT` is `true` (see [Splitting the datasets](#splitting-the-datasets-by-market)).

Listing commits fast-forward the default branch as `github-actions[bot]`. They are not opened as pull requests. The pull-request ruleset (`default-2`) bypasses that bot (and repository admins). The force-push and branch-deletion ruleset (`default-1`) has no bypass; the fetch jobs only fast-forward, so they are unaffected.

Steps (each workflow): free disk → checkout → install → `[pull_kaggle.py --slice … --market …](scripts/pull_kaggle.py)` (wait until that dataset’s latest Kaggle version is **Ready**, then merge it into `data/`, drop the kagglehub cache copy) → `[update_profiles.py](scripts/update_profiles.py)` (daily only; a failure here does not block the price publish) → fetch (`src/main.py` for daily; `[run_intraday_shards.py](scripts/run_intraday_shards.py)` for that market’s intradaily shards) → upload **fetch summary** artifact (JSON + Markdown; also written to the job summary) → `[publish_kaggle.py --slice … --market …](scripts/publish_kaggle.py)` (quality-check that slice’s CSVs, upload them, then wait until the new version is Ready) → `[batch_commit.py](scripts/batch_commit.py)` for listing CSV updates.

CI does not pass `--optional`: it soft-fails when a dataset does not exist yet, which would start that market again without its history. Publish also refuses to run when the pulled version holds other markets, since uploading one market would remove them. Auth / permission errors fail the job. Publish records counts per interval at pull time and refuses any reduction within that slice. Before upload it also rejects CSVs that are missing OHLCV columns, have no bars, or fail a row-level OHLC check (every file’s header and first bar, plus a full scan of 200 files spread across the tree — or every file when the tree is smaller). Each workflow requires only its own intervals (`1d`/`1wk`/`1mo`/`3mo` or `1m`…`90m`).

The summary includes success/fail/no-data/skip counts, **failure rate** (failed ÷ attempted), breakdowns by interval and asset class, and per-ticker messages. **No data** means Yahoo confirmed on a second request that it has no bars for that ticker and interval (delisted, renamed, or not traded); stored history is kept. Everything else, such as rate limits and outages, counts as **failed**. Exit behavior is unchanged: the job only fails the fetch step when *every* ticker fails.

### Kaggle demo notebook

`[notebooks/kaggle-returns-demo/finance-dataset-usage-demo.ipynb](notebooks/kaggle-returns-demo/finance-dataset-usage-demo.ipynb)` is a public Kaggle kernel that attaches **every** daily and intraday dataset (29) and shows how to:

1. Locate the attached dataset roots on Kaggle (including nested `/kaggle/input/datasets/…` mounts) or a local `data/` checkout
2. Count the tickers in every market and interval
3. Compare one series per market: **normalized prices** and weekly return correlation
4. Scan every ticker's monthly file for its 12-month return, by market and by sector (`profiles.csv`)
5. Run a **hybrid ARIMA–LSTM** price forecast for each market
6. Plot the latest intraday session of each market

Markets that are not attached are skipped. `notebooks/quickstart/` holds an identical copy. When adding a market to `src/markets.py`, also add it to the notebook and to `dataset_sources` in `kernel-metadata.json`; `tests/test_notebooks.py` checks all of this.

```bash
# Requires Kaggle CLI auth (same token as publish)
kaggle kernels push -p notebooks/kaggle-returns-demo
```

Kernel: [Quickstart: Using the Global Markets OHLCV Dataset](https://www.kaggle.com/code/benjaminpo/quickstart-using-the-global-markets-ohlcv-dataset). After push, open it on Kaggle, click **Save Version**, and optionally pin it on the [daily](https://www.kaggle.com/datasets/benjaminpo/finance-dataset) and [intraday](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday) dataset pages so it shows under **Code**.

### Kaggle publish


| `--market` | Market | Asset classes | `--slice daily` | `--slice intraday` |
| ---------- | ------ | ------------- | --------------- | ------------------ |
| `us` | US Stocks | `stocks_us` | [finance-dataset](https://www.kaggle.com/datasets/benjaminpo/finance-dataset) | [finance-dataset-intraday](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday) |
| `kr` | Korean Stocks | `stocks_kr` | [finance-dataset-kr](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-kr) | [finance-dataset-intraday-kr](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-kr) |
| `jp` | Japanese Stocks | `stocks_jp` | [finance-dataset-jp](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-jp) | [finance-dataset-intraday-jp](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-jp) |
| `cn` | Chinese Stocks | `stocks_cn` | [finance-dataset-cn](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-cn) | [finance-dataset-intraday-cn](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-cn) |
| `in` | Indian Stocks | `stocks_in` | [finance-dataset-in](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-in) | [finance-dataset-intraday-in](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-in) |
| `tw` | Taiwanese Stocks | `stocks_tw` | [finance-dataset-tw](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-tw) | [finance-dataset-intraday-tw](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-tw) |
| `ca` | Canadian Stocks | `stocks_ca` | [finance-dataset-ca](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-ca) | [finance-dataset-intraday-ca](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-ca) |
| `au` | Australian Stocks | `stocks_au` | [finance-dataset-au](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-au) | [finance-dataset-intraday-au](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-au) |
| `eu` | European Stocks | `stocks_eu` | [finance-dataset-eu](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-eu) | [finance-dataset-intraday-eu](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-eu) |
| `hk` | Hong Kong Stocks | `stocks_hk` | [finance-dataset-hk](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-hk) | [finance-dataset-intraday-hk](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-hk) |
| `crypto` | Crypto | `crypto` | [finance-dataset-crypto](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-crypto) | [finance-dataset-intraday-crypto](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-crypto) |
| `fx` | FX | `currencies` | [finance-dataset-fx](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-fx) | [finance-dataset-intraday-fx](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-fx) |
| `indices` | Global Indices | `indices` | [finance-dataset-indices](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-indices) | [finance-dataset-intraday-indices](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-indices) |
| `rates` | US Treasury Yields | `rates` | [finance-dataset-rates](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-rates) | — |
| `futures` | Futures | `futures` | [finance-dataset-futures](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-futures) | [finance-dataset-intraday-futures](https://www.kaggle.com/datasets/benjaminpo/finance-dataset-intraday-futures) |

Daily datasets hold `1d` `1wk` `1mo` `3mo` (+ `5d` when present); intraday datasets hold `1m`…`90m`. The US keeps the original slugs. `rates` is daily only.

```bash
export KAGGLE_API_TOKEN=...          # from https://www.kaggle.com/settings/api

# Daily
python scripts/pull_kaggle.py --slice daily --market kr
python src/main.py --market kr --intervals 1d 1wk 1mo 3mo
python scripts/update_profiles.py --market kr
python scripts/publish_kaggle.py --slice daily --market kr

# Intraday
python scripts/pull_kaggle.py --slice intraday --market kr
python scripts/run_intraday_shards.py --market kr
python scripts/publish_kaggle.py --slice intraday --market kr

# Or validate without uploading:
python scripts/publish_kaggle.py --slice daily --market kr --dry-run
```

#### Splitting the datasets by market

One-time migration from the two all-market datasets. It keeps all history.

1. Merge this change. The fetch workflows stay off, so nothing publishes during the split.
2. GitHub → **Actions** → **Split Kaggle Datasets**, for `daily` and for `intraday`: run phase **create** (dry-run first). It uploads each non-US market to its own new dataset and leaves the current one unchanged.
3. On Kaggle, new datasets start **private** and are titled with their slug. Check them, then set the title and description. The `kaggle` command below **also makes the dataset public**; to keep it private, first add `"isPrivate": true` to the generated `dataset-metadata.json`:

   ```bash
   python scripts/publish_kaggle.py --slice daily --market kr --write-metadata /tmp/kr
   kaggle datasets metadata benjaminpo/finance-dataset-kr --update -p /tmp/kr
   ```

4. Run phase **trim** for each slice. It downloads every new dataset, checks that no file is missing, then republishes the current dataset with US data only.
5. Set the repository variable `KAGGLE_MARKET_SPLIT` to `true` (Settings → Secrets and variables → Actions → Variables) to turn the fetch workflows back on.

Both phases can be re-run after a failure. Notebooks that read non-US files from the current datasets need to attach the new ones.


| Flag / env                           | Default                                       | Description                                            |
| ------------------------------------ | --------------------------------------------- | ------------------------------------------------------ |
| `--slice`                            | off                                           | `daily` or `intraday`; needs `--market`                |
| `--market`                           | off                                           | Market to pull/publish; needs `--slice`                |
| `--write-metadata`                   | off                                           | Write the dataset’s title/description JSON and exit    |
| `--update-details`                   | off                                           | Only set the tags and description on Kaggle            |
| `--handle` / `KAGGLE_DATASET_HANDLE` | slice default or `benjaminpo/finance-dataset` | Kaggle dataset slug                                    |
| `--data-dir`                         | `data`                                        | Local OHLCV root                                       |
| `--metadata`                         | slice default under `config/kaggle/`          | Dataset title/id/license metadata                      |
| `--include-intervals`                | slice intervals                               | Only count/upload these interval dirs                  |
| `--version-notes`                    | dated file-count summary                      | Notes shown on the new Kaggle version                  |
| `--dry-run` / `--optional`           | off                                           | Plan-only publish / soft-fail pull if dataset missing  |
| `--no-wait-ready`                    | off                                           | Skip Ready polling (not recommended in CI)             |
| `--ready-timeout-sec`                | `14400`                                       | Max seconds to wait for Ready                          |
| `--ready-poll-sec`                   | `60`                                          | Base poll interval (backoff increases over time)       |
| `--allow-shrink`                     | off                                           | Allow publish with fewer files than pulled             |
| `--skip-quality-check`               | off                                           | Publish even if OHLCV checks fail                      |
| `--quality-sample`                   | `200`                                         | Files scanned row-by-row; smaller trees are fully scanned |
| `--require-intervals`                | slice defaults                                | Require files for each listed interval before publish  |


Ready polling waits for the **target** version only: stale failed versions ahead of a READY current do not abort pulls, and publish targets `max_version + 1` so prior failures are skipped.

A Kaggle upload never sends the description and can clear the tags, so publish then sets both from the metadata template and leaves every other setting alone. Change them in the template, not on Kaggle. To update a page without uploading data, run `python scripts/publish_kaggle.py --slice daily --market kr --update-details`. If this step fails, the job shows a warning but still succeeds, because the data is already published.

Auth: set `KAGGLE_API_TOKEN`, or legacy `KAGGLE_USERNAME` + `KAGGLE_KEY`, or `~/.kaggle/kaggle.json`.

### First-time notes

1. Push this repo to GitHub and enable Actions.
2. Add repository secret `KAGGLE_API_TOKEN` (Settings → Secrets and variables → Actions) from [Kaggle API settings](https://www.kaggle.com/settings/api) → **Generate New Token**.
3. Let listing commits land on the default branch:
  - Set workflow permissions to **Read and write** (Settings → Actions → General → Workflow permissions) so `GITHUB_TOKEN` can push.
  - If a ruleset requires a pull request before merging into the default branch, add `github-actions[bot]` as a bypass actor on that rule. Leave force-push and branch-deletion rules with no bypass.
4. The Kaggle targets must be **normal file datasets** (CSV trees), not “Create from GitHub” / repo-synced datasets. A GitHub-synced slug returns `Incompatible Dataset Type` on upload — delete it (or use a new `--handle`) before the first publish. After create, set the public title/description on the Kaggle UI if needed (`kagglehub` creates private datasets titled with the slug).
5. For a new Kaggle account, pull each market with `--optional` once so its first publish can start without history. To split existing all-market datasets, see [Splitting the datasets by market](#splitting-the-datasets-by-market).


## Robustness

- Per-ticker `try/except` — one failure does not abort the run.
- Parallel workers (default 8) plus a short per-request sleep to ease Yahoo rate limits.
- In-process Yahoo response cache — identical ticker/interval requests are not downloaded twice in one run.
- `--skip-existing` resumes long backfills without re-downloading completed tickers.
- Corrupt or unreadable existing CSVs trigger a full refetch for that ticker rather than a crash.
- Publish runs an OHLCV quality check first and refuses the upload when bars are missing, mis-ordered, or inconsistent (`High` below `Low` / `Open` / `Close`). `--skip-quality-check` bypasses that gate.
- Exit code `2` only if **every** fetch failed; partial success exits `0`.

