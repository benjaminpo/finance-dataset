"""Unit tests for scripts.publish_kaggle."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from scripts.publish_kaggle import (
    count_data_files,
    has_kaggle_credentials,
    load_metadata,
    main,
    parse_args,
    publish,
    write_upload_metadata,
)

VALID_BAR_CSV = (
    "Datetime,Open,High,Low,Close,Adj Close,Volume\n"
    "2024-01-02T00:00:00+0000,10,11,9,10.5,10.5,100\n"
)


def _write_metadata(path: Path, handle: str = "benjaminpo/finance-dataset") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "title": "Finance Dataset",
                "id": handle,
                "licenses": [{"name": "CC0-1.0"}],
            }
        ),
        encoding="utf-8",
    )
    return path


def test_has_kaggle_credentials_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KAGGLE_API_TOKEN", raising=False)
    monkeypatch.delenv("KAGGLE_USERNAME", raising=False)
    monkeypatch.delenv("KAGGLE_KEY", raising=False)
    with patch("scripts.kaggle_util.Path.home") as home:
        home.return_value = Path("/nonexistent-home-for-test")
        assert has_kaggle_credentials() is False
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")
    assert has_kaggle_credentials() is True


def test_has_kaggle_credentials_legacy(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KAGGLE_API_TOKEN", raising=False)
    monkeypatch.setenv("KAGGLE_USERNAME", "u")
    monkeypatch.setenv("KAGGLE_KEY", "k")
    assert has_kaggle_credentials() is True


def test_count_and_write_metadata(tmp_path: Path) -> None:
    data = tmp_path / "data"
    (data / "crypto" / "1d").mkdir(parents=True)
    (data / "crypto" / "1d" / "BTC-USD.csv").write_text("a", encoding="utf-8")
    (data / ".gitkeep").write_text("", encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")

    assert count_data_files(data) == 1
    dest = write_upload_metadata(data, meta, "benjaminpo/finance-dataset")
    try:
        assert dest == data / "dataset-metadata.json"
        loaded = json.loads(dest.read_text(encoding="utf-8"))
        assert loaded["id"] == "benjaminpo/finance-dataset"
        assert count_data_files(data) == 1  # metadata not counted
    finally:
        dest.unlink(missing_ok=True)


def test_write_metadata_requires_files(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    (data / ".gitkeep").write_text("", encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    with pytest.raises(FileNotFoundError, match="No data files"):
        write_upload_metadata(data, meta, "benjaminpo/finance-dataset")


def test_load_metadata_defaults(tmp_path: Path) -> None:
    path = tmp_path / "m.json"
    path.write_text("{}", encoding="utf-8")
    meta = load_metadata(path, "owner/slug-name")
    assert meta["id"] == "owner/slug-name"
    assert meta["title"] == "Slug Name"
    assert meta["licenses"]


def test_publish_dry_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data = tmp_path / "data"
    (data / "indices" / "1d").mkdir(parents=True)
    (data / "indices" / "1d" / "GSPC.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.delenv("KAGGLE_API_TOKEN", raising=False)

    notes = publish(
        handle="benjaminpo/finance-dataset",
        data_dir=data,
        metadata=meta,
        dry_run=True,
    )
    assert "1 file" in notes
    assert not (data / "dataset-metadata.json").exists()


def test_publish_consolidates_dated_intraday_before_upload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import pandas as pd

    from scripts.kaggle_util import write_pull_state

    data = tmp_path / "data"
    folder = data / "crypto" / "5m"
    folder.mkdir(parents=True)
    now = pd.Timestamp.now(tz="UTC").floor("min")
    for offset, close in [(1, 1.0), (0, 2.0)]:
        day = (now - pd.Timedelta(days=offset)).strftime("%Y-%m-%d")
        path = folder / f"BTC-USD_{day}.csv"
        df = pd.DataFrame(
            {
                "Open": [close],
                "High": [close],
                "Low": [close],
                "Close": [close],
                "Adj Close": [close],
                "Volume": [1],
            },
            index=pd.to_datetime(
                [now - pd.Timedelta(days=offset)], utc=True
            ),
        ).rename_axis("Datetime")
        df.to_csv(path, date_format="%Y-%m-%dT%H:%M:%S%z")

    # Pretend the pull saw the pre-migration file count.
    write_pull_state(data, "benjaminpo/finance-dataset-intraday", 3, 2, intervals=("5m",))

    meta = _write_metadata(
        tmp_path / "meta.json", handle="benjaminpo/finance-dataset-intraday"
    )
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")
    mock_hub = MagicMock()
    mock_exc = MagicMock()
    mock_exc.BackendError = type("BackendError", (Exception,), {})
    with patch.dict(
        "sys.modules", {"kagglehub": mock_hub, "kagglehub.exceptions": mock_exc}
    ):
        notes = publish(
            handle="benjaminpo/finance-dataset-intraday",
            data_dir=data,
            metadata=meta,
            version_notes="intraday refresh",
            wait_ready=False,
            include_intervals=("5m",),
            required_intervals=("5m",),
        )

    assert "1 file" in notes
    assert (folder / "BTC-USD.csv").exists()
    assert list(folder.glob("BTC-USD_*.csv")) == []
    mock_hub.dataset_upload.assert_called_once()


def test_publish_uploads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data = tmp_path / "data"
    (data / "rates" / "1d").mkdir(parents=True)
    (data / "rates" / "1d" / "TNX.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")

    mock_hub = MagicMock()
    mock_exc = MagicMock()
    mock_exc.BackendError = type("BackendError", (Exception,), {})
    with patch.dict("sys.modules", {"kagglehub": mock_hub, "kagglehub.exceptions": mock_exc}):
        notes = publish(
            handle="benjaminpo/finance-dataset",
            data_dir=data,
            metadata=meta,
            version_notes="test notes",
            wait_ready=False,
        )
    assert notes == "test notes (1 file(s))"
    mock_hub.dataset_upload.assert_called_once()
    args, kwargs = mock_hub.dataset_upload.call_args
    assert args[0] == "benjaminpo/finance-dataset"
    assert Path(args[1]) == data
    assert kwargs["version_notes"] == "test notes (1 file(s))"
    assert not (data / "dataset-metadata.json").exists()


def test_publish_slice_filters_intervals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = tmp_path / "data"
    (data / "crypto" / "1d").mkdir(parents=True)
    (data / "crypto" / "1m").mkdir(parents=True)
    (data / "crypto" / "1d" / "BTC.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    (data / "crypto" / "1m" / "BTC.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")

    mock_hub = MagicMock()
    mock_exc = MagicMock()
    mock_exc.BackendError = type("BackendError", (Exception,), {})
    with patch.dict("sys.modules", {"kagglehub": mock_hub, "kagglehub.exceptions": mock_exc}):
        notes = publish(
            handle="benjaminpo/finance-dataset",
            data_dir=data,
            metadata=meta,
            version_notes="daily only",
            wait_ready=False,
            include_intervals=("1d", "1wk"),
        )
    assert "1 file" in notes
    _, kwargs = mock_hub.dataset_upload.call_args
    assert "**/1m/**" in kwargs["ignore_patterns"]
    assert "**/1d/**" not in kwargs["ignore_patterns"]


def test_publish_include_intervals_ignores_other_slice_shrink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Combined pull-state must not block publishing only the daily slice."""
    data = tmp_path / "data"
    (data / "crypto" / "1d").mkdir(parents=True)
    (data / "crypto" / "1m").mkdir(parents=True)
    (data / "crypto" / "1d" / "BTC.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    (data / "crypto" / "1m" / "BTC.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    from scripts.kaggle_util import write_pull_state

    write_pull_state(data, "benjaminpo/finance-dataset", 2, 2)
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")

    notes = publish(
        data_dir=data,
        metadata=meta,
        dry_run=True,
        include_intervals=("1d", "1wk"),
    )
    assert "1 file" in notes


def test_publish_refuses_shrink(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data = tmp_path / "data"
    (data / "rates" / "1d").mkdir(parents=True)
    (data / "rates" / "1d" / "TNX.csv").write_text("x", encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    from scripts.kaggle_util import write_pull_state

    write_pull_state(data, "benjaminpo/finance-dataset", 2, 100)
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")
    with pytest.raises(RuntimeError, match="Refusing to publish"):
        publish(data_dir=data, metadata=meta, dry_run=True)


def test_publish_refuses_missing_required_interval(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = tmp_path / "data"
    (data / "stocks_us" / "1d").mkdir(parents=True)
    (data / "stocks_us" / "1d" / "AAPL.csv").write_text("x", encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")

    with pytest.raises(RuntimeError, match="required interval.*1m"):
        publish(
            data_dir=data,
            metadata=meta,
            dry_run=True,
            required_intervals=("1d", "1m"),
        )


def test_publish_refuses_interval_shrink_even_if_total_grows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = tmp_path / "data"
    (data / "stocks_us" / "1m").mkdir(parents=True)
    (data / "stocks_us" / "1m" / "AAPL.csv").write_text("x", encoding="utf-8")
    from scripts.kaggle_util import write_pull_state

    write_pull_state(data, "benjaminpo/finance-dataset", 2, 1)
    (data / "stocks_us" / "1m" / "AAPL.csv").unlink()
    (data / "stocks_us" / "1d").mkdir(parents=True)
    for ticker in ("AAPL", "MSFT"):
        (data / "stocks_us" / "1d" / f"{ticker}.csv").write_text("x", encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")

    with pytest.raises(RuntimeError, match="Reduced interval counts: 1m 1->0"):
        publish(data_dir=data, metadata=meta, dry_run=True)


def test_publish_wait_ready_targets_max_version_plus_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Next version is max+1 so prior failed versions ahead of current are skipped."""
    from scripts.kaggle_util import DatasetSnapshot

    data = tmp_path / "data"
    (data / "rates" / "1d").mkdir(parents=True)
    (data / "rates" / "1d" / "TNX.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")

    before = DatasetSnapshot(
        handle="benjaminpo/finance-dataset",
        current_version=11,
        status="READY",
        total_bytes=10,
        pending_versions=(),
        failed_versions=(8, 10, 12, 13),
        max_version=13,
    )
    mock_hub = MagicMock()
    mock_exc = MagicMock()
    mock_exc.BackendError = type("BackendError", (Exception,), {})
    with (
        patch.dict("sys.modules", {"kagglehub": mock_hub, "kagglehub.exceptions": mock_exc}),
        patch("scripts.publish_kaggle.get_dataset_snapshot", return_value=before),
        patch("scripts.publish_kaggle.wait_until_ready") as wait,
    ):
        publish(
            handle="benjaminpo/finance-dataset",
            data_dir=data,
            metadata=meta,
            version_notes="refresh",
            wait_ready=True,
        )
    wait.assert_called_once()
    assert wait.call_args.kwargs["min_version"] == 14


def test_publish_incompatible_dataset_type(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = tmp_path / "data"
    data.mkdir()
    (data / "x.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")

    class BackendError(Exception):
        pass

    mock_hub = MagicMock()
    mock_hub.dataset_upload.side_effect = BackendError("Incompatible Dataset Type")
    mock_exc = MagicMock()
    mock_exc.BackendError = BackendError
    with patch.dict("sys.modules", {"kagglehub": mock_hub, "kagglehub.exceptions": mock_exc}):
        with pytest.raises(RuntimeError, match="GitHub-synced"):
            publish(data_dir=data, metadata=meta, dry_run=False, wait_ready=False)


def test_publish_missing_credentials(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data = tmp_path / "data"
    data.mkdir()
    (data / "x.csv").write_text("1", encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.delenv("KAGGLE_API_TOKEN", raising=False)
    monkeypatch.delenv("KAGGLE_USERNAME", raising=False)
    monkeypatch.delenv("KAGGLE_KEY", raising=False)
    with patch("scripts.kaggle_util.Path.home") as home:
        home.return_value = tmp_path / "no-kaggle-home"
        with pytest.raises(RuntimeError, match="Missing Kaggle credentials"):
            publish(data_dir=data, metadata=meta, dry_run=False)


def test_main_dry_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data = tmp_path / "data"
    data.mkdir()
    (data / "a.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.chdir(tmp_path)
    assert (
        main(
            [
                "--data-dir",
                str(data),
                "--metadata",
                str(meta),
                "--dry-run",
            ]
        )
        == 0
    )


def test_main_error(tmp_path: Path) -> None:
    assert main(["--data-dir", str(tmp_path / "missing"), "--dry-run"]) == 1


def test_parse_args_defaults() -> None:
    args = parse_args([])
    assert args.handle is None
    assert args.slice is None
    assert args.data_dir == "data"


def test_parse_args_slice() -> None:
    args = parse_args(["--slice", "intraday", "--market", "kr"])
    assert args.slice == "intraday"
    from scripts.publish_kaggle import _resolve_publish_args

    resolved = _resolve_publish_args(args)
    assert resolved["handle"] == "benjaminpo/finance-dataset-intraday-kr"
    assert resolved["asset_classes"] == ("stocks_kr",)
    assert "1m" in resolved["include_intervals"]
    assert "1d" not in resolved["include_intervals"]
    assert resolved["required_intervals"][0] == "1m"


def test_publish_refuses_ohlcv_quality_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = tmp_path / "data"
    folder = data / "stocks_us" / "1d"
    folder.mkdir(parents=True)
    (folder / "AAPL.csv").write_text(
        "Datetime,Open\n2024-01-02T00:00:00+0000,10\n",
        encoding="utf-8",
    )
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.delenv("KAGGLE_API_TOKEN", raising=False)

    with pytest.raises(RuntimeError, match="quality check failed"):
        publish(data_dir=data, metadata=meta, dry_run=True)


def test_publish_allows_yahoo_range_violation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = tmp_path / "data"
    folder = data / "stocks_us" / "1d"
    folder.mkdir(parents=True)
    (folder / "AAPL.csv").write_text(
        "Datetime,Open,High,Low,Close,Volume\n"
        "2024-01-02T00:00:00+0000,10,9,11,10,100\n",
        encoding="utf-8",
    )
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.delenv("KAGGLE_API_TOKEN", raising=False)

    notes = publish(data_dir=data, metadata=meta, dry_run=True)
    assert "1 file" in notes


def test_publish_skip_quality_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = tmp_path / "data"
    folder = data / "stocks_us" / "1d"
    folder.mkdir(parents=True)
    (folder / "AAPL.csv").write_text(
        "Datetime,Open,High,Low,Close,Volume\n"
        "2024-01-02T00:00:00+0000,10,9,11,10,100\n",
        encoding="utf-8",
    )
    meta = _write_metadata(tmp_path / "meta.json")
    monkeypatch.delenv("KAGGLE_API_TOKEN", raising=False)

    notes = publish(
        data_dir=data,
        metadata=meta,
        dry_run=True,
        skip_quality_check=True,
    )
    assert "1 file" in notes


def test_main_quality_failure(tmp_path: Path) -> None:
    data = tmp_path / "data"
    folder = data / "stocks_us" / "1d"
    folder.mkdir(parents=True)
    (folder / "AAPL.csv").write_text("not,a,csv\n", encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    assert (
        main(
            [
                "--data-dir",
                str(data),
                "--metadata",
                str(meta),
                "--dry-run",
            ]
        )
        == 1
    )


@pytest.mark.parametrize(("slice_name", "interval", "uploaded"), [
    ("daily", "1d", True),
    ("intraday", "1m", False),
])
def test_publish_profiles_only_with_daily_slice(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    slice_name: str,
    interval: str,
    uploaded: bool,
) -> None:
    from kagglehub.gcs_upload import filtered_walk

    from scripts.kaggle_util import get_slice

    data = tmp_path / "data"
    bars = data / "stocks_us" / interval
    bars.mkdir(parents=True)
    (bars / "TSLA.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    (data / "profiles.csv").write_text("Symbol,Sector\nTSLA,Auto\n", encoding="utf-8")
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")

    # Not a bar file: excluded from counts and from the OHLCV check.
    assert count_data_files(data) == 1
    with (
        patch("scripts.publish_kaggle.get_dataset_snapshot", side_effect=RuntimeError("404")),
        patch("scripts.publish_kaggle.set_dataset_details", return_value=True),
        patch("kagglehub.dataset_upload") as upload,
    ):
        publish(
            data_dir=data,
            metadata=_write_metadata(tmp_path / "meta.json"),
            include_intervals=get_slice(slice_name).intervals,
            wait_ready=False,
        )
    patterns = upload.call_args.kwargs["ignore_patterns"]
    files = {
        name
        for _, _, names in filtered_walk(base_dir=str(data), ignore_patterns=patterns)
        for name in names
    }
    assert "TSLA.csv" in files
    assert ("profiles.csv" in files) is uploaded


def test_write_metadata_only_writes_the_file(tmp_path: Path) -> None:
    out = tmp_path / "meta"
    assert main(["--slice", "daily", "--market", "kr", "--write-metadata", str(out)]) == 0
    meta = json.loads((out / "dataset-metadata.json").read_text(encoding="utf-8"))
    assert meta["id"] == "benjaminpo/finance-dataset-kr"
    assert "stocks_kr/" in meta["description"]
    assert "stocks_jp/" not in meta["description"]


def test_main_requires_market_with_slice(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--slice", "daily", "--dry-run"]) == 1
    assert "--market" in capsys.readouterr().err


def test_publish_retries_a_rate_limited_upload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = tmp_path / "data"
    (data / "rates" / "1d").mkdir(parents=True)
    (data / "rates" / "1d" / "TNX.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")
    monkeypatch.setattr("scripts.kaggle_util.time.sleep", lambda _sec: None)
    with (
        patch("scripts.publish_kaggle.get_dataset_snapshot", side_effect=RuntimeError("404")),
        patch("scripts.publish_kaggle.set_dataset_details", return_value=True),
        patch(
            "kagglehub.dataset_upload", side_effect=[RuntimeError("429 Client Error"), None]
        ) as upload,
    ):
        publish(
            handle="benjaminpo/finance-dataset",
            data_dir=data,
            metadata=_write_metadata(tmp_path / "meta.json"),
            wait_ready=False,
        )
    assert upload.call_count == 2


@pytest.mark.parametrize("failure", [None, RuntimeError("details\nrefused")])
def test_publish_sets_details_after_processing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failure: Exception | None,
) -> None:
    data = tmp_path / "data"
    (data / "rates" / "1d").mkdir(parents=True)
    (data / "rates" / "1d" / "TNX.csv").write_text(VALID_BAR_CSV, encoding="utf-8")
    meta = _write_metadata(tmp_path / "meta.json")
    meta.write_text(
        json.dumps({**json.loads(meta.read_text(encoding="utf-8")), "keywords": ["finance"], "description": "About"}),
        encoding="utf-8",
    )
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")
    monkeypatch.setenv("GITHUB_ACTIONS", "true")

    calls = MagicMock()
    calls.details.return_value = True
    calls.details.side_effect = failure
    with (
        patch("scripts.publish_kaggle.get_dataset_snapshot", side_effect=RuntimeError("404")),
        patch("kagglehub.dataset_upload", calls.upload),
        patch("scripts.publish_kaggle.wait_until_ready", calls.ready),
        patch("scripts.publish_kaggle.set_dataset_details", calls.details),
    ):
        publish(handle="benjaminpo/finance-dataset", data_dir=data, metadata=meta)

    assert [call[0] for call in calls.mock_calls] == ["upload", "ready", "details"]
    calls.details.assert_called_once_with(
        "benjaminpo/finance-dataset", tags=["finance"], description="About"
    )
    warned = (
        "::warning::Could not set the tags and description of "
        "benjaminpo/finance-dataset: details refused"
    )
    assert (warned in capsys.readouterr().out) is (failure is not None)


def test_intraday_metadata_notes_only_for_crypto() -> None:
    path = Path(__file__).resolve().parents[1] / "config/kaggle/dataset-metadata-intraday.json"

    crypto = load_metadata(path, "owner/slug", "crypto")["description"]
    fx = load_metadata(path, "owner/slug", "fx")["description"]

    assert "Older history" in crypto
    assert "Older history" not in fx
    assert "{{" not in crypto + fx


@pytest.mark.parametrize("dry_run", [False, True])
def test_update_details_uploads_nothing(dry_run: bool) -> None:
    from scripts.publish_kaggle import main

    argv = ["--slice", "daily", "--market", "kr", "--update-details"]
    with (
        patch("kagglehub.dataset_upload") as upload,
        patch("scripts.publish_kaggle.set_dataset_details", return_value=True) as details,
    ):
        assert main(argv + (["--dry-run"] if dry_run else [])) == 0
    upload.assert_not_called()
    assert details.call_count == (0 if dry_run else 1)
    if not dry_run:
        assert details.call_args.args == ("benjaminpo/finance-dataset-kr",)
        assert "## All datasets" in details.call_args.kwargs["description"]
