"""Unit tests for scripts.split_kaggle_datasets, run against a fake Kaggle."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest
from kagglehub.gcs_upload import filtered_walk

from scripts import publish_kaggle, pull_kaggle, split_kaggle_datasets
from scripts.kaggle_util import DatasetSnapshot, get_slice
from scripts.split_kaggle_datasets import main
from src.markets import MARKETS

BAR = (
    "Datetime,Open,High,Low,Close,Adj Close,Volume\n"
    "2024-01-02T00:00:00+0000,10,11,9,10.5,10.5,100\n"
)
CLASSES = [name for market in MARKETS.values() for name in market.asset_classes]
SOURCE = "benjaminpo/finance-dataset"


class FakeKaggle:
    """Stores each dataset as a directory and applies the real upload filter."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.versions: dict[str, int] = {}
        self.uploads: list[str] = []
        self.no_archive: set[tuple[str, int]] = set()

    def path(self, handle: str) -> Path:
        return self.root / "store" / handle

    def files(self, handle: str) -> set[str]:
        base = self.path(handle)
        return {p.relative_to(base).as_posix() for p in base.rglob("*") if p.is_file()}

    def snapshot(self, handle: str, **_: object) -> DatasetSnapshot:
        if handle not in self.versions:
            # What Kaggle really answers for a dataset that does not exist.
            raise RuntimeError("403 Client Error. You don't have permission to access resource")
        version = self.versions[handle]
        return DatasetSnapshot(handle, version, "READY", 1, (), (), version)

    def upload(self, handle: str, path: str, *, version_notes: str, ignore_patterns) -> None:
        dest = self.path(handle)
        shutil.rmtree(dest, ignore_errors=True)
        for folder, _dirs, names in filtered_walk(base_dir=path, ignore_patterns=ignore_patterns):
            for name in names:
                target = dest / (Path(folder) / name).relative_to(path)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(Path(folder) / name, target)
        self.versions[handle] = self.versions.get(handle, 0) + 1
        self.uploads.append(handle)

    def download(self, handle: str, **_: object) -> Path:
        cache = self.root / "cache" / handle
        shutil.copytree(self.path(handle), cache)
        return cache


@pytest.fixture
def kaggle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeKaggle:
    fake = FakeKaggle(tmp_path)
    monkeypatch.setenv("KAGGLE_API_TOKEN", "tok")
    monkeypatch.setattr("kagglehub.dataset_upload", fake.upload)
    monkeypatch.setattr(publish_kaggle, "set_dataset_details", lambda *_args, **_kwargs: True)
    for module in (publish_kaggle, split_kaggle_datasets, pull_kaggle):
        monkeypatch.setattr(module, "get_dataset_snapshot", fake.snapshot)
        monkeypatch.setattr(module, "wait_until_ready", fake.snapshot)
    monkeypatch.setattr(split_kaggle_datasets, "list_own_datasets", lambda: set(fake.versions))
    monkeypatch.setattr(
        split_kaggle_datasets,
        "version_has_archive",
        lambda handle, version: (handle, version) not in fake.no_archive,
    )
    for module in (split_kaggle_datasets, pull_kaggle):
        monkeypatch.setattr(module, "_download_dataset", fake.download)

    base = fake.path(SOURCE)
    for name in CLASSES:
        for interval in ("1d", "1wk", "1mo", "3mo"):
            (base / name / interval).mkdir(parents=True)
            (base / name / interval / "X.csv").write_text(BAR, encoding="utf-8")
    rows = "".join(f"{n},{n},S,I,T\n" for n in CLASSES if n.startswith("stocks_"))
    (base / "profiles.csv").write_text(
        "Symbol,AssetClass,Sector,Industry,UpdatedAt\n" + rows, encoding="utf-8"
    )
    fake.versions[SOURCE] = 5
    return fake


def _run(tmp_path: Path, phase: str, *extra: str) -> int:
    data = tmp_path / "data"
    shutil.rmtree(data, ignore_errors=True)
    return main(["--slice", "daily", "--phase", phase, "--data-dir", str(data), *extra])


def test_split_moves_every_file_to_one_dataset(tmp_path: Path, kaggle: FakeKaggle) -> None:
    before = kaggle.files(SOURCE)
    assert _run(tmp_path, "create") == 0
    assert kaggle.files(SOURCE) == before
    assert len(kaggle.uploads) == len(MARKETS) - 1

    assert _run(tmp_path, "trim") == 0
    after: list[str] = []
    for key in MARKETS:
        target = get_slice("daily", key)
        files = kaggle.files(target.handle)
        profiles = kaggle.path(target.handle) / "profiles.csv"
        if target.asset_classes[0].startswith("stocks_"):
            lines = profiles.read_text(encoding="utf-8").splitlines()
            assert [line.split(",")[1] for line in lines[1:]] == list(target.asset_classes)
        else:
            assert not profiles.exists()
        bars = files - {"profiles.csv", "dataset-metadata.json"}
        assert {name.split("/")[0] for name in bars} == set(target.asset_classes)
        after.extend(bars)
    assert sorted(after) == sorted(before - {"profiles.csv"})

    uploads = len(kaggle.uploads)
    assert _run(tmp_path, "trim") == 0
    assert len(kaggle.uploads) == uploads


def test_create_rerun_only_uploads_what_is_missing(tmp_path: Path, kaggle: FakeKaggle) -> None:
    assert _run(tmp_path, "create") == 0
    missing = get_slice("daily", "kr").handle
    del kaggle.versions[missing]
    kaggle.uploads.clear()
    assert _run(tmp_path, "create") == 0
    assert kaggle.uploads == [missing]


def test_create_rerun_replaces_versions_without_an_archive(
    tmp_path: Path, kaggle: FakeKaggle
) -> None:
    assert _run(tmp_path, "create") == 0
    broken = get_slice("daily", "cn").handle
    kaggle.no_archive.add((broken, 1))
    kaggle.uploads.clear()
    assert _run(tmp_path, "create") == 0
    assert kaggle.uploads == [broken]
    assert kaggle.versions[broken] == 2


@pytest.mark.parametrize("damage", ["missing", "truncated"])
def test_trim_refuses_an_incomplete_copy(
    tmp_path: Path, kaggle: FakeKaggle, damage: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(tmp_path, "create") == 0
    copy = kaggle.path(get_slice("daily", "jp").handle) / "stocks_jp" / "1d" / "X.csv"
    if damage == "missing":
        copy.unlink()
    else:
        copy.write_text("x", encoding="utf-8")
    before = kaggle.files(SOURCE)
    assert _run(tmp_path, "trim") == 1
    assert "Nothing was trimmed" in capsys.readouterr().err
    assert kaggle.files(SOURCE) == before


def test_trim_before_create_changes_nothing(tmp_path: Path, kaggle: FakeKaggle) -> None:
    assert _run(tmp_path, "trim") == 1
    assert kaggle.uploads == []


def test_create_stops_when_the_dataset_list_is_wrong(
    tmp_path: Path, kaggle: FakeKaggle, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(split_kaggle_datasets, "list_own_datasets", set)
    assert _run(tmp_path, "create") == 1
    assert kaggle.uploads == []


def test_dry_run_uploads_nothing(tmp_path: Path, kaggle: FakeKaggle) -> None:
    assert _run(tmp_path, "create", "--dry-run") == 0
    assert kaggle.uploads == []


def test_refuses_unknown_asset_class_and_dirty_data_dir(
    tmp_path: Path, kaggle: FakeKaggle, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(tmp_path, "create", "--dry-run") == 0
    args = ["--slice", "daily", "--phase", "create", "--data-dir", str(tmp_path / "data")]
    assert main(args) == 1
    assert "already holds data files" in capsys.readouterr().err
    extra = kaggle.path(SOURCE) / "bonds" / "1d"
    extra.mkdir(parents=True)
    (extra / "X.csv").write_text(BAR, encoding="utf-8")
    assert _run(tmp_path, "create") == 1
    assert "without a market: bonds" in capsys.readouterr().err


def test_us_publish_is_refused_until_the_split_is_done(
    tmp_path: Path, kaggle: FakeKaggle, capsys: pytest.CaptureFixture[str]
) -> None:
    """The scheduled US job must not wipe the other markets."""
    args = ["--slice", "daily", "--market", "us", "--data-dir", str(tmp_path / "data")]
    assert pull_kaggle.main(args) == 0
    assert publish_kaggle.main(args) == 1
    assert "also holds other markets" in capsys.readouterr().err
    assert kaggle.uploads == []

    shutil.rmtree(tmp_path / "data")
    assert _run(tmp_path, "create") == 0
    assert _run(tmp_path, "trim") == 0
    shutil.rmtree(tmp_path / "data")
    assert pull_kaggle.main(args) == 0
    assert publish_kaggle.main(args) == 0


def test_publish_restores_local_profiles(tmp_path: Path, kaggle: FakeKaggle) -> None:
    assert _run(tmp_path, "create") == 0
    local = tmp_path / "data" / "profiles.csv"
    assert local.read_bytes() == (kaggle.path(SOURCE) / "profiles.csv").read_bytes()
