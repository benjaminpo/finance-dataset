"""Shared Kaggle helpers for pull/publish (ready polling, credentials, counts)."""

from __future__ import annotations

import os
import random
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TypeVar

from src.markets import get_market

METADATA_NAME = "dataset-metadata.json"
PULL_STATE_NAME = ".kaggle-pull-state.json"
# Sector / industry table at the root of the daily dataset. Not a bar file, so it
# is left out of file counts and the OHLCV check, but pull and upload carry it.
PROFILES_NAME = "profiles.csv"
SKIP_COUNT_NAMES = {".gitkeep", METADATA_NAME, PULL_STATE_NAME, ".DS_Store"}

READY_STATUS_NAMES = {"READY"}
FAILED_STATUS_NAMES = {"FAILED", "DELETED"}

# Base slugs: daily/weekly cumulative vs intradaily bars. Each market in
# src/markets.py adds its suffix; the US uses the base slugs themselves.
DAILY_HANDLE = "benjaminpo/finance-dataset"
INTRADAY_HANDLE = "benjaminpo/finance-dataset-intraday"
DAILY_METADATA = "config/kaggle/dataset-metadata.json"
INTRADAY_METADATA = "config/kaggle/dataset-metadata-intraday.json"

# All cumulative intervals belong on the daily dataset.
# CI fetches 1d, 1wk, 1mo, and 3mo. 5d is uploaded when present, not required.
DAILY_INTERVALS: tuple[str, ...] = ("1d", "5d", "1wk", "1mo", "3mo")
DAILY_REQUIRE_INTERVALS: tuple[str, ...] = ("1d", "1wk", "1mo", "3mo")
INTRADAY_INTERVALS: tuple[str, ...] = (
    "1m",
    "2m",
    "5m",
    "15m",
    "30m",
    "60m",
    "90m",
)
INTRADAY_REQUIRE_INTERVALS: tuple[str, ...] = INTRADAY_INTERVALS
# Yahoo's 1h interval is the same bars as 60m. Keep the label so publish
# ignore-patterns drop leftover 1h directories instead of re-uploading them.
RETIRED_INTERVALS: tuple[str, ...] = ("1h",)
KNOWN_INTERVALS: tuple[str, ...] = DAILY_INTERVALS + INTRADAY_INTERVALS + RETIRED_INTERVALS

# Every job on the account shares Kaggle's request limit, so one can hit it
# because of the others. Give up only after this long.
RATE_LIMIT_TIMEOUT_SEC = 1800.0
RATE_LIMIT_FIRST_WAIT_SEC = 30.0
RATE_LIMIT_MAX_WAIT_SEC = 300.0

T = TypeVar("T")


@dataclass(frozen=True)
class DatasetSlice:
    """Named Kaggle publish/pull target (daily vs intradaily)."""

    name: str
    handle: str
    metadata: str
    intervals: tuple[str, ...]
    require_intervals: tuple[str, ...]
    # None = every asset class (a dataset that is not split by market).
    asset_classes: tuple[str, ...] | None = None
    market: str | None = None


SLICES: dict[str, DatasetSlice] = {
    "daily": DatasetSlice(
        name="daily",
        handle=DAILY_HANDLE,
        metadata=DAILY_METADATA,
        intervals=DAILY_INTERVALS,
        require_intervals=DAILY_REQUIRE_INTERVALS,
    ),
    "intraday": DatasetSlice(
        name="intraday",
        handle=INTRADAY_HANDLE,
        metadata=INTRADAY_METADATA,
        intervals=INTRADAY_INTERVALS,
        require_intervals=INTRADAY_REQUIRE_INTERVALS,
    ),
}


def get_slice(name: str, market: str | None = None) -> DatasetSlice:
    """Return the slice *name*, narrowed to one *market* when given."""
    key = name.strip().lower()
    try:
        base = SLICES[key]
    except KeyError as exc:
        known = ", ".join(sorted(SLICES))
        raise ValueError(f"Unknown Kaggle slice {name!r}; expected one of: {known}") from exc
    if market is None:
        return base
    found = get_market(market)
    if key not in found.slices:
        raise ValueError(f"Market {found.key!r} has no {key} dataset")
    return replace(
        base,
        name=f"{base.name}-{found.key}",
        handle=f"{base.handle}{found.suffix}",
        asset_classes=found.asset_classes,
        market=found.key,
    )


def resolve_cli_slice(name: str | None, market: str | None) -> DatasetSlice | None:
    """Resolve ``--slice`` / ``--market``, which are only valid together."""
    if name is None and market is None:
        return None
    if name is None or market is None:
        # Without a market the slice would mean every asset class, and would
        # publish all of them to the US dataset.
        raise ValueError("--slice and --market must be used together")
    return get_slice(name, market)


def asset_class_ignore_patterns(
    data_dir: Path, asset_classes: tuple[str, ...] | list[str]
) -> list[str]:
    """kagglehub ignore_patterns that drop directories outside *asset_classes*."""
    allowed = set(asset_classes)
    return [
        f"{path.name}/*"  # fnmatch's * also matches "/"
        for path in sorted(data_dir.iterdir())
        if path.is_dir() and path.name not in allowed
    ]


def interval_ignore_patterns(include_intervals: tuple[str, ...] | list[str]) -> list[str]:
    """kagglehub ignore_patterns that drop files outside *include_intervals*."""
    include = set(include_intervals)
    patterns = [f"**/{interval}/**" for interval in KNOWN_INTERVALS if interval not in include]
    if include.isdisjoint(DAILY_INTERVALS):
        # profiles.csv belongs to the daily dataset only.
        patterns.append(PROFILES_NAME)
    return patterns


def has_kaggle_credentials() -> bool:
    if os.environ.get("KAGGLE_API_TOKEN"):
        return True
    if os.environ.get("KAGGLE_USERNAME") and os.environ.get("KAGGLE_KEY"):
        return True
    home = Path.home() / ".kaggle"
    return (home / "access_token").is_file() or (home / "kaggle.json").is_file()


def split_handle(handle: str) -> tuple[str, str]:
    parts = handle.strip("/").split("/")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"Invalid Kaggle dataset handle: {handle!r}")
    return parts[0], parts[1]


def iter_data_files(
    data_dir: Path,
    *,
    intervals: tuple[str, ...] | list[str] | None = None,
    asset_classes: tuple[str, ...] | list[str] | None = None,
) -> Iterator[Path]:
    """Yield files that pull/publish treat as dataset payload."""
    if not data_dir.is_dir():
        return
    allowed = set(intervals) if intervals is not None else None
    for path in data_dir.rglob("*"):
        if not path.is_file() or path.name in SKIP_COUNT_NAMES:
            continue
        if path == data_dir / PROFILES_NAME:
            continue
        if allowed is not None:
            parts = path.relative_to(data_dir).parts
            if len(parts) < 3 or parts[1] not in allowed:
                continue
        if (
            asset_classes is not None
            and path.relative_to(data_dir).parts[0] not in asset_classes
        ):
            continue
        yield path


def count_data_files(
    data_dir: Path,
    *,
    intervals: tuple[str, ...] | list[str] | None = None,
    asset_classes: tuple[str, ...] | list[str] | None = None,
) -> int:
    return sum(
        1 for _ in iter_data_files(data_dir, intervals=intervals, asset_classes=asset_classes)
    )


def _count_by_part(
    data_dir: Path,
    part: int,
    *,
    intervals: tuple[str, ...] | list[str] | None,
    asset_classes: tuple[str, ...] | list[str] | None,
) -> dict[str, int]:
    """Count ``asset_class/interval/file`` paths by the path component *part*."""
    counts: dict[str, int] = {}
    for path in iter_data_files(data_dir, intervals=intervals, asset_classes=asset_classes):
        parts = path.relative_to(data_dir).parts
        if len(parts) >= 3:
            counts[parts[part]] = counts.get(parts[part], 0) + 1
    return dict(sorted(counts.items()))


def count_data_files_by_interval(
    data_dir: Path,
    *,
    intervals: tuple[str, ...] | list[str] | None = None,
    asset_classes: tuple[str, ...] | list[str] | None = None,
) -> dict[str, int]:
    """Count files per interval in the ``asset_class/interval/file`` layout."""
    return _count_by_part(data_dir, 1, intervals=intervals, asset_classes=asset_classes)


def count_data_files_by_asset_class(
    data_dir: Path,
    *,
    intervals: tuple[str, ...] | list[str] | None = None,
) -> dict[str, int]:
    """Count files per asset class in the ``asset_class/interval/file`` layout."""
    return _count_by_part(data_dir, 0, intervals=intervals, asset_classes=None)


def _status_name(value: object) -> str:
    if value is None:
        return ""
    name = getattr(value, "name", None)
    if isinstance(name, str):
        return name.upper()
    text = str(value)
    if "." in text:
        text = text.rsplit(".", 1)[-1]
    return text.upper()


@dataclass(frozen=True)
class DatasetSnapshot:
    handle: str
    current_version: int
    status: str
    total_bytes: int
    pending_versions: tuple[int, ...]
    failed_versions: tuple[int, ...]
    max_version: int
    # Versions the API listed. Kaggle only returns the most recent ~10, so a
    # number between current and max can be missing from the listing entirely.
    listed_versions: tuple[int, ...] = ()

    @property
    def is_ready(self) -> bool:
        if (
            self.status not in READY_STATUS_NAMES
            or self.pending_versions
            or self.current_version <= 0
        ):
            return False
        if self.current_version == self.max_version:
            return True
        ahead = range(self.current_version + 1, self.max_version + 1)
        if self.listed_versions:
            # Versions outside the listing window are old, not in flight.
            listed = set(self.listed_versions)
            ahead = [v for v in ahead if v in listed]
        # Failed versions ahead of current are not in-flight processing.
        return all(v in self.failed_versions for v in ahead)


def is_rate_limit_error(exc: BaseException) -> bool:
    """True when Kaggle rejected a request with 429 Too Many Requests."""
    status = getattr(getattr(exc, "response", None), "status_code", None)
    if status is None:
        status = getattr(exc, "error_code", None)
    if status is not None:
        return int(status) == 429
    text = str(exc).lower()
    return "429 client error" in text or "too many requests" in text


def _retry_after_sec(exc: BaseException) -> float:
    headers = getattr(getattr(exc, "response", None), "headers", None) or {}
    try:
        return max(0.0, float(headers.get("Retry-After", 0)))
    except (TypeError, ValueError):  # Retry-After may also be a date
        return 0.0


def retry_rate_limit(call: Callable[[], T], what: str) -> T:
    """
    Run *call*, waiting and trying again while Kaggle answers 429.

    Kaggle refuses a rate-limited request outright, so repeating it is safe.
    Any other error is raised at once.
    """
    deadline = time.monotonic() + RATE_LIMIT_TIMEOUT_SEC
    wait = RATE_LIMIT_FIRST_WAIT_SEC
    while True:
        try:
            return call()
        except Exception as exc:  # noqa: BLE001 — kagglehub raises various HTTP errors
            if not is_rate_limit_error(exc):
                raise
            # Random extra time keeps parallel jobs from retrying together.
            delay = max(wait, _retry_after_sec(exc)) * random.uniform(1.0, 1.5)
            if time.monotonic() + delay > deadline:
                raise
            print(
                f"WARNING: Kaggle rate limit reached during {what}. "
                f"Retrying in {delay:.0f}s...",
                flush=True,
            )
        time.sleep(delay)
        wait = min(wait * 2, RATE_LIMIT_MAX_WAIT_SEC)


def get_dataset_snapshot(handle: str) -> DatasetSnapshot:
    """Fetch current dataset version/status from the Kaggle API."""
    from kagglehub.clients import build_kaggle_client
    from kagglehub.exceptions import handle_call
    from kagglesdk.datasets.types.dataset_api_service import (
        ApiGetDatasetRequest,
        ApiGetDatasetStatusRequest,
    )

    owner, slug = split_handle(handle)
    with build_kaggle_client() as api_client:
        req = ApiGetDatasetRequest()
        req.owner_slug = owner
        req.dataset_slug = slug
        dataset = retry_rate_limit(
            lambda: handle_call(lambda: api_client.datasets.dataset_api_client.get_dataset(req)),
            f"GetDataset {handle}",
        )

        status_req = ApiGetDatasetStatusRequest()
        status_req.owner_slug = owner
        status_req.dataset_slug = slug
        status_resp = retry_rate_limit(
            lambda: handle_call(
                lambda: api_client.datasets.dataset_api_client.get_dataset_status(status_req)
            ),
            f"GetDatasetStatus {handle}",
        )

    versions = list(getattr(dataset, "versions", None) or [])
    pending: list[int] = []
    failed: list[int] = []
    listed: list[int] = []
    max_version = int(getattr(dataset, "current_version_number", 0) or 0)
    for ver in versions:
        number = int(getattr(ver, "version_number", 0) or 0)
        max_version = max(max_version, number)
        if number > 0:
            listed.append(number)
        name = _status_name(getattr(ver, "status", None))
        if name in FAILED_STATUS_NAMES:
            failed.append(number)
        elif name and name not in READY_STATUS_NAMES:
            pending.append(number)

    return DatasetSnapshot(
        handle=handle,
        current_version=int(getattr(dataset, "current_version_number", 0) or 0),
        status=_status_name(getattr(status_resp, "status", None)),
        total_bytes=int(getattr(dataset, "total_bytes", 0) or 0),
        pending_versions=tuple(sorted(pending)),
        failed_versions=tuple(sorted(failed)),
        max_version=max_version,
        listed_versions=tuple(sorted(listed)),
    )


# Settings Kaggle returns that an update has to send back: it replaces them all,
# so one left out would be cleared (or, for is_private, make the dataset public).
_KEPT_SETTINGS = (
    "title",
    "subtitle",
    "description",
    "is_private",
    "licenses",
    "collaborators",
    "data",
    "expected_update_frequency",
    "user_specified_sources",
)


def _same_text(left: str | None, right: str | None) -> bool:
    """Compare page text, ignoring line-ending style and outer whitespace."""
    return (left or "").replace("\r\n", "\n").strip() == (right or "").replace("\r\n", "\n").strip()


def set_dataset_details(handle: str, *, tags: list[str], description: str) -> bool:
    """
    Set the dataset's tags and description, leaving its other settings as they are.

    An empty value keeps what is on Kaggle. Returns False when nothing had to
    change. Raises RuntimeError when Kaggle does not accept the new values.
    """
    from kagglehub.clients import build_kaggle_client
    from kagglehub.exceptions import handle_call
    from kagglesdk.datasets.types.dataset_api_service import (
        ApiGetDatasetMetadataRequest,
        ApiUpdateDatasetMetadataRequest,
    )
    from kagglesdk.datasets.types.dataset_types import DatasetSettings

    owner, slug = split_handle(handle)
    with build_kaggle_client() as api_client:
        client = api_client.datasets.dataset_api_client

        def read_info():
            req = ApiGetDatasetMetadataRequest()
            req.owner_slug = owner
            req.dataset_slug = slug
            resp = retry_rate_limit(
                lambda: handle_call(lambda: client.get_dataset_metadata(req)),
                f"GetDatasetMetadata {handle}",
            )
            if resp.error_message or resp.info is None:
                raise RuntimeError(
                    f"could not read the settings of {handle}: {resp.error_message}"
                )
            return resp.info

        info = read_info()
        new_tags = bool(tags) and set(info.keywords or []) != set(tags)
        new_description = bool(description) and not _same_text(info.description, description)
        if not new_tags and not new_description:
            return False

        settings = DatasetSettings()
        for name in _KEPT_SETTINGS:
            value = getattr(info, name)
            if value is not None:
                setattr(settings, name, value)
        settings.keywords = list(tags or info.keywords or [])
        if new_description:
            settings.description = description
        update = ApiUpdateDatasetMetadataRequest()
        update.owner_slug = owner
        update.dataset_slug = slug
        update.settings = settings
        result = retry_rate_limit(
            lambda: handle_call(lambda: client.update_dataset_metadata(update)),
            f"UpdateDatasetMetadata {handle}",
        )
        if result.errors:
            raise RuntimeError(f"Kaggle rejected the new details: {'; '.join(result.errors)}")

        # Kaggle can drop a tag without reporting an error, so read them back.
        saved = read_info()
        live = set(saved.keywords or [])
        if tags and live != set(tags):
            raise RuntimeError(f"Kaggle kept {sorted(live)} instead of {sorted(tags)}")
        if description and not _same_text(saved.description, description):
            raise RuntimeError("Kaggle did not save the new description")
    return True


def list_own_datasets() -> set[str]:
    """
    Handles of every dataset the authenticated account owns, private included.

    GetDataset answers 403 both for a dataset that does not exist and for one
    we may not read, so this list is the only reliable existence check.
    """
    from kagglehub.clients import build_kaggle_client
    from kagglehub.exceptions import handle_call
    from kagglesdk.datasets.types.dataset_api_service import ApiListDatasetsRequest
    from kagglesdk.datasets.types.dataset_enums import DatasetSelectionGroup

    handles: set[str] = set()
    with build_kaggle_client() as api_client:
        page = 1
        while True:
            req = ApiListDatasetsRequest()
            req.group = DatasetSelectionGroup.DATASET_SELECTION_GROUP_MY
            req.page = page
            resp = retry_rate_limit(
                lambda: handle_call(
                    lambda: api_client.datasets.dataset_api_client.list_datasets(req)
                ),
                "ListDatasets",
            )
            found = {str(item.ref) for item in resp.datasets or []}
            # Stop on an empty page, or if the API repeats the last one.
            if found <= handles:
                return handles
            handles |= found
            page += 1


def exception_response_text(exc: BaseException) -> str:
    """Best-effort response body for a Kaggle HTTP error."""
    response = getattr(exc, "response", None)
    if response is None:
        return ""
    try:
        return str(getattr(response, "text", "") or "")
    except Exception:  # noqa: BLE001 — body may be unreadable after close
        return ""


def is_missing_dataset_error(exc: BaseException) -> bool:
    text = f"{exc}\n{exception_response_text(exc)}".lower()
    markers = (
        "404",
        "not found",
        "does not exist",
        "couldn't find",
        "could not find",
        "no dataset",
    )
    return any(m in text for m in markers)


def is_missing_archive_error(exc: BaseException) -> bool:
    """
    True when a Ready version has files but no zip bundle.

    Kaggle's DownloadDataset call then returns 404 ``No gcs url found``.
    Retrying the same version does not create the bundle, but its files can
    still be downloaded one by one.
    """
    text = f"{exc}\n{exception_response_text(exc)}".lower()
    return "no gcs url found" in text


def versioned_dataset_handle(handle: str, version: int | None) -> str:
    """Return *handle* pinned to *version*, or the unversioned handle."""
    base = handle.split("/versions/", 1)[0].strip("/")
    if version is None:
        return base
    return f"{base}/versions/{int(version)}"


def version_has_archive(handle: str, version: int) -> bool:
    """
    True when *version* has a downloadable zip bundle.

    Probes DownloadDataset and closes the response without reading the archive.
    """
    import requests
    from kagglehub.clients import build_kaggle_client
    from kagglesdk.datasets.types.dataset_api_service import ApiDownloadDatasetRequest

    req = ApiDownloadDatasetRequest()
    req.owner_slug, req.dataset_slug = split_handle(handle)
    req.dataset_version_number = version
    try:
        with build_kaggle_client() as api_client:
            resp = retry_rate_limit(
                lambda: api_client.datasets.dataset_api_client.download_dataset(req),
                f"DownloadDataset {handle} v{version}",
            )
    except requests.HTTPError as exc:
        status = getattr(getattr(exc, "response", None), "status_code", None)
        if status == 404 or is_missing_archive_error(exc):
            return False
        raise
    except Exception as exc:  # noqa: BLE001 — kaggle client wraps some HTTP errors
        if is_missing_archive_error(exc) or is_missing_dataset_error(exc):
            return False
        raise
    close = getattr(resp, "close", None)
    if callable(close):
        close()
    return True


def list_dataset_files(handle: str, version: int, *, max_files: int) -> dict[str, int] | None:
    """Return {file path: size in bytes} for *version*, or None above *max_files*."""
    from kagglehub.clients import build_kaggle_client
    from kagglehub.exceptions import handle_call
    from kagglesdk.datasets.types.dataset_api_service import ApiListDatasetFilesRequest

    req = ApiListDatasetFilesRequest()
    req.owner_slug, req.dataset_slug = split_handle(handle)
    req.dataset_version_number = version
    req.page_size = 200
    files: dict[str, int] = {}
    with build_kaggle_client() as api_client:
        client = api_client.datasets.dataset_api_client
        while True:
            page = retry_rate_limit(
                lambda: handle_call(lambda: client.list_dataset_files(req)),
                f"ListDatasetFiles {handle} v{version}",
            )
            if page.error_message:
                raise RuntimeError(f"Could not list {handle} v{version}: {page.error_message}")
            files.update({item.name: int(item.total_bytes) for item in page.files or []})
            if len(files) > max_files:
                return None
            if not page.next_page_token:
                return files
            req.page_token = page.next_page_token


def newest_archived_version(
    handle: str,
    current_version: int,
    *,
    max_back: int = 12,
) -> int | None:
    """
    Newest version strictly older than *current_version* whose zip bundle exists.

    Returns None when no recent version has a GCS bundle URL.
    """
    if current_version <= 1:
        return None

    oldest = max(1, current_version - max_back)
    for version in range(current_version - 1, oldest - 1, -1):
        if version_has_archive(handle, version):
            return version
    return None


def is_transient_dataset_access_error(exc: BaseException) -> bool:
    """
    True for brief 403/permission errors right after creating a private dataset.

    kagglehub can create + upload a new dataset, then GetDataset returns 403
    until Kaggle finishes registering it. Treat that as "not ready yet".
    """
    text = str(exc).lower()
    if "403" not in text and "permission" not in text and "forbidden" not in text:
        return False
    # Permanent auth failures should still abort — missing token / wrong user.
    permanent = (
        "invalid credentials",
        "unauthorized",
        "401",
        "api token",
        "authentication failed",
    )
    return not any(p in text for p in permanent)


def _ready_poll_interval(elapsed_sec: float, base_poll_sec: float) -> float:
    """Poll faster early, then settle on *base_poll_sec* for long Kaggle jobs."""
    if elapsed_sec < 300:
        return min(base_poll_sec, 15.0)
    if elapsed_sec < 1800:
        return min(base_poll_sec, 30.0)
    return base_poll_sec


def wait_until_ready(
    handle: str,
    *,
    min_version: int | None = None,
    timeout_sec: float = 14400,
    poll_sec: float = 60,
) -> DatasetSnapshot:
    """
    Block until the dataset's latest version is Ready and current.

    Kaggle accepts uploads asynchronously ("Files are being processed...").
    Pulling before that finishes returns the previous Ready version, which
    makes a partial fetch look complete and wipes the in-flight version.
    """
    started = time.monotonic()
    deadline = started + timeout_sec
    last: DatasetSnapshot | None = None
    while True:
        try:
            last = get_dataset_snapshot(handle)
        except Exception as exc:  # noqa: BLE001 — retry transient 403 after create
            if not is_transient_dataset_access_error(exc):
                raise
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Timed out after {timeout_sec:.0f}s waiting for {handle} to be Ready "
                    f"(min_version={min_version}). Last error: {exc}"
                ) from exc
            elapsed = time.monotonic() - started
            print(
                f"Waiting for Kaggle dataset access ({handle}: {exc}; "
                f"elapsed={elapsed:.0f}s)...",
                flush=True,
            )
            time.sleep(_ready_poll_interval(elapsed, poll_sec))
            continue

        version_ok = min_version is None or last.current_version >= min_version
        # Only abort when the specific version we are waiting for failed (publish).
        # Stale failures (e.g. v12/v13 while waiting for a new v14) must not abort,
        # and must not block pulling the current READY version either.
        if min_version is not None and min_version in last.failed_versions:
            raise RuntimeError(
                f"Kaggle dataset {handle} has failed version(s) "
                f"{list(last.failed_versions)}; current={last.current_version} "
                f"status={last.status}"
            )
        if last.is_ready and version_ok:
            elapsed = time.monotonic() - started
            print(
                f"Kaggle dataset ready: {handle} v{last.current_version} "
                f"({last.total_bytes} bytes, waited {elapsed:.0f}s)",
                flush=True,
            )
            return last

        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Timed out after {timeout_sec:.0f}s waiting for {handle} to be Ready "
                f"(min_version={min_version}). Last snapshot: current=v{last.current_version} "
                f"max=v{last.max_version} status={last.status} "
                f"pending={list(last.pending_versions)}"
            )

        elapsed = time.monotonic() - started
        detail = (
            f"current=v{last.current_version} max=v{last.max_version} "
            f"status={last.status} pending={list(last.pending_versions)} "
            f"elapsed={elapsed:.0f}s"
        )
        if min_version is not None:
            detail += f" waiting_for>=v{min_version}"
        print(f"Waiting for Kaggle processing ({detail})...", flush=True)
        time.sleep(_ready_poll_interval(elapsed, poll_sec))


def write_pull_state(
    data_dir: Path,
    handle: str,
    version: int,
    file_count: int,
    *,
    intervals: tuple[str, ...] | list[str] | None = None,
    asset_classes: tuple[str, ...] | list[str] | None = None,
) -> Path:
    import json

    path = Path(data_dir) / PULL_STATE_NAME
    path.write_text(
        json.dumps(
            {
                "handle": handle,
                "version": version,
                "file_count": file_count,
                "interval_counts": count_data_files_by_interval(
                    data_dir, intervals=intervals, asset_classes=asset_classes
                ),
                # Every class on disk, so publish can tell when the pulled
                # version held markets that this slice would drop.
                "asset_class_counts": count_data_files_by_asset_class(
                    data_dir, intervals=intervals
                ),
                "intervals": list(intervals) if intervals is not None else None,
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    return path


def read_pull_state(data_dir: Path) -> dict | None:
    import json

    path = Path(data_dir) / PULL_STATE_NAME
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def clear_pull_state(data_dir: Path) -> None:
    path = Path(data_dir) / PULL_STATE_NAME
    path.unlink(missing_ok=True)
