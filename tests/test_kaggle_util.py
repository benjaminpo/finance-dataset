"""Unit tests for scripts.kaggle_util."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from scripts.kaggle_util import (
    DatasetSnapshot,
    count_data_files,
    count_data_files_by_interval,
    get_dataset_snapshot,
    get_slice,
    interval_ignore_patterns,
    is_missing_archive_error,
    is_missing_dataset_error,
    is_rate_limit_error,
    is_transient_dataset_access_error,
    list_dataset_files,
    newest_archived_version,
    read_pull_state,
    retry_rate_limit,
    split_handle,
    versioned_dataset_handle,
    wait_until_ready,
    write_pull_state,
)


def test_split_handle() -> None:
    assert split_handle("benjaminpo/finance-dataset") == ("benjaminpo", "finance-dataset")
    with pytest.raises(ValueError, match="Invalid"):
        split_handle("nope")


def test_count_skips_state_files(tmp_path: Path) -> None:
    data = tmp_path / "data"
    (data / "crypto" / "1d").mkdir(parents=True)
    (data / "crypto" / "1d" / "BTC.csv").write_text("x", encoding="utf-8")
    (data / ".gitkeep").write_text("", encoding="utf-8")
    (data / "dataset-metadata.json").write_text("{}", encoding="utf-8")
    write_pull_state(data, "owner/slug", 2, 1)
    assert count_data_files(data) == 1
    assert count_data_files_by_interval(data) == {"1d": 1}


def test_count_filters_intervals(tmp_path: Path) -> None:
    data = tmp_path / "data"
    (data / "crypto" / "1d").mkdir(parents=True)
    (data / "crypto" / "1m").mkdir(parents=True)
    (data / "crypto" / "1d" / "BTC.csv").write_text("x", encoding="utf-8")
    (data / "crypto" / "1m" / "BTC.csv").write_text("x", encoding="utf-8")
    assert count_data_files(data, intervals=("1d",)) == 1
    assert count_data_files_by_interval(data, intervals=("1m",)) == {"1m": 1}


def test_get_slice_and_ignore_patterns() -> None:
    daily = get_slice("daily")
    assert daily.handle == "benjaminpo/finance-dataset"
    assert "1d" in daily.intervals
    assert "1m" not in daily.intervals
    assert daily.require_intervals == ("1d", "1wk", "1mo", "3mo")
    intradaily = get_slice("intraday")
    assert intradaily.handle.endswith("-intraday")
    assert "1h" not in intradaily.intervals
    assert "**/1d/**" in interval_ignore_patterns(intradaily.intervals)
    assert "**/1h/**" in interval_ignore_patterns(intradaily.intervals)
    assert "**/1m/**" not in interval_ignore_patterns(intradaily.intervals)
    with pytest.raises(ValueError, match="Unknown Kaggle slice"):
        get_slice("weekly")


def test_pull_state_roundtrip(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    write_pull_state(data, "owner/slug", 3, 42)
    assert read_pull_state(data) == {
        "handle": "owner/slug",
        "version": 3,
        "file_count": 42,
        "interval_counts": {},
        "asset_class_counts": {},
        "intervals": None,
    }


def test_is_missing_dataset_error() -> None:
    assert is_missing_dataset_error(RuntimeError("404 Not Found"))
    assert is_missing_dataset_error(RuntimeError("Dataset does not exist"))
    assert not is_missing_dataset_error(RuntimeError("403 permission"))


def test_is_missing_archive_error() -> None:
    plain = RuntimeError("404 Client Error. Resource not found")
    assert is_missing_archive_error(plain) is False
    missing = RuntimeError("404 Client Error")
    missing.response = type("Resp", (), {"text": '{"error":{"message":"No gcs url found"}}'})()
    assert is_missing_archive_error(missing) is True


def test_versioned_dataset_handle() -> None:
    assert versioned_dataset_handle("owner/slug", None) == "owner/slug"
    assert versioned_dataset_handle("owner/slug", 77) == "owner/slug/versions/77"
    assert versioned_dataset_handle("owner/slug/versions/9", 8) == "owner/slug/versions/8"


def _list_files(pages: list, max_files: int):
    client = MagicMock()
    client.__enter__.return_value = client
    client.datasets.dataset_api_client.list_dataset_files.side_effect = pages
    with patch("kagglehub.clients.build_kaggle_client", return_value=client):
        return list_dataset_files("owner/slug", 5, max_files=max_files)


def _page(names: list[str], token: str = "", error: str = "") -> MagicMock:
    files = [MagicMock(total_bytes=7) for _ in names]
    for item, name in zip(files, names):
        item.name = name
    return MagicMock(files=files, next_page_token=token, error_message=error)


def test_list_dataset_files_reads_every_page_up_to_the_limit() -> None:
    pages = [_page(["a.csv", "b.csv"], token="next"), _page(["c.csv"])]
    assert _list_files(pages, 3) == {"a.csv": 7, "b.csv": 7, "c.csv": 7}
    assert _list_files(pages, 2) is None


def test_list_dataset_files_raises_on_api_error() -> None:
    with pytest.raises(RuntimeError, match="nope"):
        _list_files([_page([], error="nope")], 3)


def test_newest_archived_version_skips_missing_bundle() -> None:
    import requests

    closed: list[int] = []

    class _Resp:
        def close(self) -> None:
            closed.append(1)

    def download(req: object) -> _Resp:
        version = getattr(req, "dataset_version_number")
        if version == 78:
            err = requests.HTTPError("404 Client Error")
            err.response = type(  # type: ignore[attr-defined]
                "Resp",
                (),
                {"status_code": 404, "text": '{"error":{"message":"No gcs url found"}}'},
            )()
            raise err
        return _Resp()

    client = MagicMock()
    client.__enter__.return_value = client
    client.datasets.dataset_api_client.download_dataset.side_effect = download
    with patch("kagglehub.clients.build_kaggle_client", return_value=client):
        assert newest_archived_version("benjaminpo/finance-dataset", 78) == 77
    assert closed == [1]


def test_newest_archived_version_none_when_current_is_first() -> None:
    assert newest_archived_version("owner/slug", 1) is None


def test_newest_archived_version_reraises_unexpected_http_error() -> None:
    import requests

    def download(req: object) -> None:
        err = requests.HTTPError("500 Server Error")
        err.response = type("Resp", (), {"status_code": 500, "text": "boom"})()
        raise err

    client = MagicMock()
    client.__enter__.return_value = client
    client.datasets.dataset_api_client.download_dataset.side_effect = download
    with (
        patch("kagglehub.clients.build_kaggle_client", return_value=client),
        pytest.raises(requests.HTTPError, match="500"),
    ):
        newest_archived_version("owner/slug", 4, max_back=1)


def test_newest_archived_version_returns_none_when_window_has_no_bundle() -> None:
    def download(req: object) -> None:
        raise RuntimeError("404 not found")

    client = MagicMock()
    client.__enter__.return_value = client
    client.datasets.dataset_api_client.download_dataset.side_effect = download
    with patch("kagglehub.clients.build_kaggle_client", return_value=client):
        assert newest_archived_version("owner/slug", 3, max_back=1) is None


def test_is_transient_dataset_access_error() -> None:
    assert is_transient_dataset_access_error(
        RuntimeError(
            "403 Client Error. You don't have permission to access resource "
            "at URL: .../GetDataset"
        )
    )
    assert not is_transient_dataset_access_error(RuntimeError("401 unauthorized"))
    assert not is_transient_dataset_access_error(RuntimeError("404 Not Found"))


def test_wait_until_ready_retries_transient_403() -> None:
    snap = DatasetSnapshot(
        handle="o/s",
        current_version=1,
        status="READY",
        total_bytes=10,
        pending_versions=(),
        failed_versions=(),
        max_version=1,
    )
    with patch(
        "scripts.kaggle_util.get_dataset_snapshot",
        side_effect=[
            RuntimeError("403 Client Error. You don't have permission"),
            snap,
        ],
    ):
        assert wait_until_ready("o/s", timeout_sec=2, poll_sec=0.01).current_version == 1


def test_wait_until_ready_success() -> None:
    snap = DatasetSnapshot(
        handle="o/s",
        current_version=2,
        status="READY",
        total_bytes=10,
        pending_versions=(),
        failed_versions=(),
        max_version=2,
    )
    with patch("scripts.kaggle_util.get_dataset_snapshot", return_value=snap):
        assert wait_until_ready("o/s", timeout_sec=1, poll_sec=0.01).current_version == 2


def test_wait_until_ready_timeout() -> None:
    snap = DatasetSnapshot(
        handle="o/s",
        current_version=1,
        status="READY",
        total_bytes=10,
        pending_versions=(2,),
        failed_versions=(),
        max_version=2,
    )
    with patch("scripts.kaggle_util.get_dataset_snapshot", return_value=snap):
        with pytest.raises(TimeoutError, match="Timed out"):
            wait_until_ready("o/s", min_version=2, timeout_sec=0.05, poll_sec=0.01)


def test_wait_until_ready_failed_version() -> None:
    snap = DatasetSnapshot(
        handle="o/s",
        current_version=1,
        status="READY",
        total_bytes=10,
        pending_versions=(),
        failed_versions=(2,),
        max_version=2,
    )
    with patch("scripts.kaggle_util.get_dataset_snapshot", return_value=snap):
        with pytest.raises(RuntimeError, match="failed version"):
            wait_until_ready("o/s", min_version=2, timeout_sec=1, poll_sec=0.01)


def test_wait_until_ready_ignores_stale_failed_version() -> None:
    """Pull should use current READY even if a newer upload failed."""
    snap = DatasetSnapshot(
        handle="o/s",
        current_version=7,
        status="READY",
        total_bytes=10,
        pending_versions=(),
        failed_versions=(8,),
        max_version=8,
    )
    assert snap.is_ready is True
    with patch("scripts.kaggle_util.get_dataset_snapshot", return_value=snap):
        assert wait_until_ready("o/s", timeout_sec=1, poll_sec=0.01).current_version == 7


def test_wait_until_ready_ignores_stale_failures_while_waiting_for_newer() -> None:
    """Publish must not abort on older failed versions while a newer one is pending."""
    pending = DatasetSnapshot(
        handle="o/s",
        current_version=11,
        status="READY",
        total_bytes=10,
        pending_versions=(14,),
        failed_versions=(8, 10, 12, 13),
        max_version=14,
    )
    ready = DatasetSnapshot(
        handle="o/s",
        current_version=14,
        status="READY",
        total_bytes=10,
        pending_versions=(),
        failed_versions=(8, 10, 12, 13),
        max_version=14,
    )
    with patch(
        "scripts.kaggle_util.get_dataset_snapshot",
        side_effect=[pending, ready],
    ):
        assert (
            wait_until_ready("o/s", min_version=14, timeout_sec=2, poll_sec=0.01).current_version
            == 14
        )


def test_dataset_snapshot_not_ready_when_pending() -> None:
    snap = DatasetSnapshot(
        handle="o/s",
        current_version=1,
        status="READY",
        total_bytes=1,
        pending_versions=(2,),
        failed_versions=(),
        max_version=2,
    )
    assert snap.is_ready is False


def test_dataset_snapshot_ready_when_gap_is_outside_listing_window() -> None:
    """Kaggle lists only recent versions; an unlisted one between current and max is old."""
    snap = DatasetSnapshot(
        handle="o/s",
        current_version=59,
        status="READY",
        total_bytes=1,
        pending_versions=(),
        failed_versions=tuple(range(61, 71)),
        max_version=70,
        listed_versions=tuple(range(61, 71)),
    )
    assert snap.is_ready is True
    with patch("scripts.kaggle_util.get_dataset_snapshot", return_value=snap):
        assert wait_until_ready("o/s", timeout_sec=1, poll_sec=0.01).current_version == 59


def test_dataset_snapshot_not_ready_when_listed_newer_version_not_failed() -> None:
    snap = DatasetSnapshot(
        handle="o/s",
        current_version=59,
        status="READY",
        total_bytes=1,
        pending_versions=(),
        failed_versions=(61,),
        max_version=62,
        listed_versions=(59, 61, 62),
    )
    assert snap.is_ready is False


def test_list_own_datasets_reads_every_page() -> None:
    from scripts.kaggle_util import list_own_datasets

    pages = {1: ["me/a", "me/b"], 2: ["me/c"]}
    client = MagicMock()
    client.__enter__.return_value = client
    client.datasets.dataset_api_client.list_datasets.side_effect = lambda req: SimpleNamespace(
        datasets=[SimpleNamespace(ref=ref) for ref in pages.get(req.page, [])]
    )
    with patch("kagglehub.clients.build_kaggle_client", return_value=client):
        assert list_own_datasets() == {"me/a", "me/b", "me/c"}


def _http_error(status: int, headers: dict[str, str] | None = None) -> Exception:
    import requests

    response = SimpleNamespace(status_code=status, headers=headers or {}, text="", url="u")
    return requests.HTTPError(f"{status} Client Error", response=response)


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record waits, and let them move the clock, instead of sleeping."""
    waits: list[float] = []
    monkeypatch.setattr("scripts.kaggle_util.time.sleep", waits.append)
    monkeypatch.setattr("scripts.kaggle_util.time.monotonic", lambda: sum(waits))
    monkeypatch.setattr("scripts.kaggle_util.random.uniform", lambda low, high: low)
    return waits


def test_is_rate_limit_error() -> None:
    from kagglehub.exceptions import BackendError

    assert is_rate_limit_error(_http_error(429))
    assert is_rate_limit_error(BackendError("slow down", 429))
    assert is_rate_limit_error(RuntimeError("429 Client Error: Too Many Requests"))
    assert not is_rate_limit_error(_http_error(404))
    assert not is_rate_limit_error(BackendError("Incompatible Dataset Type"))
    # A 429 inside a name or size is not a rate limit.
    assert not is_rate_limit_error(RuntimeError("bad file 429.csv"))


def test_retry_rate_limit_waits_longer_each_time(sleeps: list[float]) -> None:
    call = MagicMock(side_effect=[_http_error(429), _http_error(429), "ok"])
    assert retry_rate_limit(call, "test") == "ok"
    assert sleeps == [30, 60]


def test_retry_rate_limit_honours_retry_after(sleeps: list[float]) -> None:
    date = "Wed, 21 Oct 2026 07:28:00 GMT"
    call = MagicMock(
        side_effect=[
            _http_error(429, {"Retry-After": "90"}),
            _http_error(429, {"Retry-After": date}),
            "ok",
        ]
    )
    assert retry_rate_limit(call, "test") == "ok"
    assert sleeps == [90, 60]


def test_retry_rate_limit_raises_other_errors_at_once(sleeps: list[float]) -> None:
    call = MagicMock(side_effect=_http_error(500))
    with pytest.raises(Exception, match="500"):
        retry_rate_limit(call, "test")
    assert call.call_count == 1
    assert sleeps == []


def test_retry_rate_limit_gives_up(sleeps: list[float]) -> None:
    with pytest.raises(Exception, match="429"):
        retry_rate_limit(MagicMock(side_effect=_http_error(429)), "test")
    assert 1500 <= sum(sleeps) <= 1800


def test_get_dataset_snapshot_survives_a_rate_limit(sleeps: list[float]) -> None:
    client = MagicMock()
    client.__enter__.return_value = client
    api = client.datasets.dataset_api_client
    api.get_dataset.side_effect = [
        _http_error(429),
        SimpleNamespace(versions=[], current_version_number=3, total_bytes=10),
    ]
    api.get_dataset_status.side_effect = [_http_error(429), SimpleNamespace(status="READY")]
    with patch("kagglehub.clients.build_kaggle_client", return_value=client):
        snap = get_dataset_snapshot("o/s")
    assert (snap.current_version, snap.status) == (3, "READY")
    assert sleeps == [30, 30]


def _fake_metadata_client(infos: list, errors: list[str] | None = None) -> MagicMock:
    from kagglesdk.datasets.types.dataset_api_service import (
        ApiGetDatasetMetadataResponse,
        ApiUpdateDatasetMetadataResponse,
    )

    responses = []
    for info in infos:
        resp = ApiGetDatasetMetadataResponse()
        resp.info = info
        responses.append(resp)
    updated = ApiUpdateDatasetMetadataResponse()
    updated.errors = errors or []
    client = MagicMock()
    api = client.__enter__.return_value.datasets.dataset_api_client
    api.get_dataset_metadata.side_effect = responses
    api.update_dataset_metadata.return_value = updated
    return client


def _dataset_info(tags: list[str]):
    from kagglesdk.datasets.types.dataset_types import DatasetInfo, SettingsLicense

    cc0 = SettingsLicense()
    cc0.name = "CC0-1.0"
    info = DatasetInfo()
    info.title = "Title"
    info.subtitle = "Subtitle"
    info.description = "Description"
    info.is_private = True
    info.licenses = [cc0]
    info.user_specified_sources = "Yahoo Finance"
    info.keywords = tags
    return info


def test_set_dataset_details_keeps_other_settings() -> None:
    from scripts.kaggle_util import set_dataset_details

    client = _fake_metadata_client([_dataset_info([]), _dataset_info(["investing", "finance"])])
    with patch("kagglehub.clients.build_kaggle_client", return_value=client):
        assert set_dataset_details("owner/slug", tags=["finance", "investing"], description="") is True

    api = client.__enter__.return_value.datasets.dataset_api_client
    request = api.update_dataset_metadata.call_args.args[0]
    assert (request.owner_slug, request.dataset_slug) == ("owner", "slug")
    sent = request.settings
    assert sent.keywords == ["finance", "investing"]
    assert (sent.title, sent.subtitle, sent.description) == ("Title", "Subtitle", "Description")
    assert sent.is_private is True
    assert [item.name for item in sent.licenses] == ["CC0-1.0"]
    assert sent.user_specified_sources == "Yahoo Finance"


def test_set_dataset_details_skips_matching_tags() -> None:
    from scripts.kaggle_util import set_dataset_details

    client = _fake_metadata_client([_dataset_info(["investing", "finance"])])
    with patch("kagglehub.clients.build_kaggle_client", return_value=client):
        assert set_dataset_details("owner/slug", tags=["finance", "investing"], description="") is False
    api = client.__enter__.return_value.datasets.dataset_api_client
    api.update_dataset_metadata.assert_not_called()


@pytest.mark.parametrize(
    ("errors", "message"),
    [(["bad tag"], "rejected the new details: bad tag"), ([], "Kaggle kept")],
)
def test_set_dataset_details_reports_refused_tags(errors: list[str], message: str) -> None:
    from scripts.kaggle_util import set_dataset_details

    client = _fake_metadata_client([_dataset_info([]), _dataset_info(["finance"])], errors)
    with (
        patch("kagglehub.clients.build_kaggle_client", return_value=client),
        pytest.raises(RuntimeError, match=message),
    ):
        set_dataset_details("owner/slug", tags=["finance", "investing"], description="")


def test_set_dataset_details_needs_the_current_settings() -> None:
    from scripts.kaggle_util import set_dataset_details

    client = _fake_metadata_client([None])
    with (
        patch("kagglehub.clients.build_kaggle_client", return_value=client),
        pytest.raises(RuntimeError, match="could not read the settings"),
    ):
        set_dataset_details("owner/slug", tags=["finance"], description="")
    api = client.__enter__.return_value.datasets.dataset_api_client
    api.update_dataset_metadata.assert_not_called()


def _info_with_description(text: str):
    info = _dataset_info(["finance"])
    info.description = text
    return info


def test_set_dataset_details_updates_only_the_description() -> None:
    from scripts.kaggle_util import set_dataset_details

    # Kaggle may return the saved text with other line endings.
    client = _fake_metadata_client([_dataset_info(["finance"]), _info_with_description("New\r\ntext\r\n")])
    with patch("kagglehub.clients.build_kaggle_client", return_value=client):
        assert set_dataset_details("owner/slug", tags=[], description="New\ntext") is True
    api = client.__enter__.return_value.datasets.dataset_api_client
    sent = api.update_dataset_metadata.call_args.args[0].settings
    assert sent.description == "New\ntext"
    assert sent.keywords == ["finance"]
    assert (sent.title, sent.subtitle, sent.is_private) == ("Title", "Subtitle", True)


def test_set_dataset_details_reports_an_unsaved_description() -> None:
    from scripts.kaggle_util import set_dataset_details

    client = _fake_metadata_client([_dataset_info(["finance"]), _dataset_info(["finance"])])
    with (
        patch("kagglehub.clients.build_kaggle_client", return_value=client),
        pytest.raises(RuntimeError, match="did not save the new description"),
    ):
        set_dataset_details("owner/slug", tags=["finance"], description="New")
