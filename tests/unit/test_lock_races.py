"""Another holder writes between a lock's two reads: nobody may be lost."""

from __future__ import annotations

import io
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from det.runtime.approval import ApprovalError
from det.runtime.approval_store.lake_store import LakeApprovalStore
from det.runtime.lake import LakeRef, clear_memory_lakes, open_lake
from det.runtime.lake.backends.fsspec_backend import _FsspecBackend
from det.runtime.lease import LeaseHeldError, dataset_lock_body, dataset_lock_lake, lake_store
from det.runtime.lease.dataset_lock import (
    LakeDatasetLockStore,
    dataset_lock_path,
    read_dataset_lock,
)
from det.runtime.lease.lake_store import LakeLeaseStore

DATASET = "example_api.events_v1"


class FakeGcs:
    """Google Cloud Storage as gcsfs shows it: generations, a listing cache, its real errors."""

    def __init__(self) -> None:
        self.files: dict[str, tuple[int, bytes]] = {}
        self.cached: dict[str, int] = {}
        self.generation = 0

    def _check(self, key: str, wanted: int) -> None:
        if self.files.get(key, (0, b""))[0] != wanted:
            validate_response = pytest.importorskip("gcsfs.retry").validate_response
            validate_response(412, b'{"error": {"code": 412, "message": "conditionNotMet"}}', key)

    def _put(self, key: str, data: bytes) -> None:
        self.generation += 1
        self.files[key] = self.generation, data

    def exists(self, key: str) -> bool:
        return key in self.files

    isfile = exists

    def makedirs(self, key: str, exist_ok: bool) -> None: ...

    def info(self, key: str) -> dict[str, Any]:
        if key not in self.files:
            raise FileNotFoundError(key)
        return {"generation": self.cached.setdefault(key, self.files[key][0])}

    def invalidate_cache(self, key: str) -> None:
        self.cached.pop(key, None)

    def open(self, key: str, mode: str) -> io.BytesIO:
        if "w" in mode:
            return _Upload(self, key)
        if key not in self.files:
            raise FileNotFoundError(key)
        return io.BytesIO(self.files[key][1])

    def rm(self, key: str) -> None:
        if self.files.pop(key, None) is None:
            raise FileNotFoundError(key)
        self.invalidate_cache(key)

    def pipe(self, key: str, data: bytes, mode: str) -> None:
        self._check(key, 0)
        self._put(key, data)
        self.invalidate_cache(key)

    def call(self, method: str, path: str, *args: str, **options: Any) -> None:
        key = f"{args[0]}/{args[1]}" if args else f"{path.split('/')[-2]}/{options['name']}"
        self._check(key, int(options["ifGenerationMatch"]))
        if method == "DELETE":
            del self.files[key]
        else:
            self._put(key, options["data"])


class _Upload(io.BytesIO):
    def __init__(self, fs: FakeGcs, key: str) -> None:
        super().__init__()
        self.fs, self.key = fs, key

    def close(self) -> None:
        if not self.closed:
            self.fs._put(self.key, self.getvalue())
            self.fs.invalidate_cache(self.key)
        super().close()


@pytest.fixture(params=["local", "memory", "gs"])
def lake(request: pytest.FixtureRequest, tmp_path: Path) -> Any:
    clear_memory_lakes()
    if request.param == "gs":
        pytest.importorskip("gcsfs")
        yield LakeRef(_FsspecBackend(FakeGcs(), "gs"), "bucket/lake")
    else:
        yield open_lake(
            str(tmp_path / "lake") if request.param == "local" else "memory://races", tmp_path
        )
    clear_memory_lakes()


@pytest.fixture
def store(lake: LakeRef) -> LakeDatasetLockStore:
    return LakeDatasetLockStore(lake)


def _shared(store: LakeDatasetLockStore, owner: str) -> Any:
    return store.acquire_shared(dataset_id=DATASET, command="load", ttl_sec=120, owner=owner)


def _exclusive(store: LakeDatasetLockStore, **options: Any) -> Any:
    return store.acquire_exclusive(
        dataset_id=DATASET, command="migrate", ttl_sec=120, owner="migrate", **options
    )


def _owners(store: LakeDatasetLockStore) -> list[str]:
    body = read_dataset_lock(dataset_lock_path(store.lake, DATASET)) or {}
    return sorted(row["owner"] for row in body.get("shared") or [])


def _after_first_read(monkeypatch: Any, act: Callable[[], object]) -> list[bool]:
    """Run *act* once, right after the lock file is next read."""
    ran: list[bool] = []

    def read(path: LakeRef) -> dict[str, Any] | None:
        body = read_dataset_lock(path)
        if not ran:
            ran.append(True)
            act()
        return body

    monkeypatch.setattr(dataset_lock_body, "read_dataset_lock", read)
    monkeypatch.setattr(dataset_lock_lake, "read_dataset_lock", read)
    return ran


def _expire_all(store: LakeDatasetLockStore) -> None:
    """Leave a lock file with no live holder."""
    path = dataset_lock_path(store.lake, DATASET)
    body = read_dataset_lock(path)
    assert body is not None
    for row in body["shared"]:
        row["expires_at"] = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
    path.write_bytes(json.dumps(body).encode())


def test_two_loads_are_both_listed(store: LakeDatasetLockStore, monkeypatch: Any) -> None:
    _shared(store, "first")
    ran = _after_first_read(monkeypatch, lambda: _shared(store, "other"))
    _shared(store, "mine")
    assert ran
    assert _owners(store) == ["first", "mine", "other"]


def test_a_migration_does_not_push_out_a_load(
    store: LakeDatasetLockStore, monkeypatch: Any
) -> None:
    _shared(store, "crashed")
    _expire_all(store)
    ran = _after_first_read(monkeypatch, lambda: _shared(store, "load"))
    with pytest.raises(LeaseHeldError):
        _exclusive(store, wait=False)
    assert ran
    assert _owners(store) == ["load"]


def test_a_waiting_migration_keeps_every_load(
    store: LakeDatasetLockStore, monkeypatch: Any
) -> None:
    _shared(store, "first")
    ran = _after_first_read(monkeypatch, lambda: _shared(store, "other"))
    with pytest.raises(LeaseHeldError):
        _exclusive(store, wait_sec=0, poll_interval=0.01)
    assert ran
    assert _owners(store) == ["first", "other"]


def test_changing_the_lock_keeps_a_new_load(store: LakeDatasetLockStore, monkeypatch: Any) -> None:
    _shared(store, "first")
    ran = _after_first_read(monkeypatch, lambda: _shared(store, "other"))
    changed = dataset_lock_body.cas_mutate_lock(
        dataset_lock_path(store.lake, DATASET),
        dataset_id=DATASET,
        mutate=lambda body, _exists: body | {"note": 1},
    )
    assert ran
    assert changed is not None
    assert _owners(store) == ["first", "other"]


def test_releasing_without_a_version_keeps_a_new_load(
    store: LakeDatasetLockStore, monkeypatch: Any
) -> None:
    mine = _shared(store, "mine")
    mine.version = None
    ran = _after_first_read(monkeypatch, lambda: _shared(store, "other"))
    store.release(mine)
    assert ran
    assert _owners(store) == ["other"]


def test_a_lock_released_while_being_read_can_be_taken(
    store: LakeDatasetLockStore, monkeypatch: Any
) -> None:
    other = _shared(store, "other")
    path = dataset_lock_path(store.lake, DATASET)
    real = type(path).object_version
    ran: list[bool] = []

    def version(ref: LakeRef) -> str | None:
        found = real(ref)
        if not ran:
            ran.append(True)
            store.release(other)
        return found

    monkeypatch.setattr(type(path), "object_version", version)
    _shared(store, "mine")
    assert ran
    assert _owners(store) == ["mine"]


def test_a_renewed_lease_is_not_taken_over(lake: LakeRef, monkeypatch: Any) -> None:
    store = LakeLeaseStore(lake)
    window = {
        "pipeline": "example_api.events",
        "interval_start": "2026-01-01",
        "interval_end": "2026-01-02",
        "command": "load",
        "ttl_sec": 120,
    }
    lease = store.acquire(**window, owner="holder")
    held = lake_store.read_lock(lease.path)
    assert held is not None
    held["expires_at"] = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
    lease.path.write_bytes(json.dumps(held).encode())
    lease.version = lease.path.object_version()
    real, ran = lake_store.read_lock, []

    def read(path: LakeRef) -> dict[str, Any] | None:
        body = real(path)
        if not ran:
            ran.append(True)
            store.refresh(lease)
        return body

    monkeypatch.setattr(lake_store, "read_lock", read)
    with pytest.raises(LeaseHeldError):
        store.acquire(**window, owner="thief")
    assert (real(lease.path) or {})["owner"] == "holder"


def test_a_holder_that_lost_track_can_still_renew_and_release(store: LakeDatasetLockStore) -> None:
    """Its version is out of date, because another load has joined since."""
    mine = _shared(store, "mine")
    _shared(store, "other")
    store.refresh(mine)
    store.ensure_held(mine)
    assert _owners(store) == ["mine", "other"]
    _shared(store, "third")
    store.release(mine)
    assert _owners(store) == ["other", "third"]


def test_a_lock_recreated_while_being_read_can_be_taken(
    store: LakeDatasetLockStore, monkeypatch: Any
) -> None:
    first = _shared(store, "first")
    real, ran = LakeRef.object_version, []

    def version(ref: LakeRef) -> str | None:
        if ran:
            return real(ref)
        ran.append(True)
        store.release(first)
        missing = real(ref)
        _shared(store, "other")
        return missing

    monkeypatch.setattr(LakeRef, "object_version", version)
    _shared(store, "mine")
    assert _owners(store) == ["mine", "other"]


APPROVAL = "apr_0123456789abcdef"


@pytest.fixture
def approvals(lake: LakeRef) -> LakeApprovalStore:
    store = LakeApprovalStore(lake)
    expires = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
    store.create({"id": APPROVAL, "status": "unused", "expires_at": expires})
    return store


def _after_first_load(
    store: LakeApprovalStore, monkeypatch: Any, act: Callable[[], object]
) -> list[bool]:
    real, ran = store._load_versioned, []

    def load(approval_id: str) -> tuple[dict[str, Any], str]:
        found = real(approval_id)
        if not ran:
            ran.append(True)
            act()
        return found

    monkeypatch.setattr(store, "_load_versioned", load)
    return ran


@pytest.mark.parametrize("change", ["release", "consume", "touch_heartbeat"])
def test_a_new_claim_is_left_alone(
    approvals: LakeApprovalStore, monkeypatch: Any, change: str
) -> None:
    """The first run's claim was released, and another run claimed the approval."""
    approvals.claim(APPROVAL, claimed_by="dead")

    def reclaim() -> None:
        approvals.release(APPROVAL, released_by="someone")
        approvals.claim(APPROVAL, claimed_by="alive")

    ran = _after_first_load(approvals, monkeypatch, reclaim)
    options = {"released_by": "ops"} if change == "release" else {}
    with pytest.raises(ApprovalError) as exc:
        getattr(approvals, change)(APPROVAL, **options)
    assert ran
    assert exc.value.code == "approval_conflict"
    now = approvals.load(APPROVAL)
    assert (now["status"], now["claimed_by"]) == ("claimed", "alive")
    assert approvals._claim_ref(APPROVAL).exists()


def test_finishing_unclaimed_work_does_not_use_up_a_new_claim(
    approvals: LakeApprovalStore, monkeypatch: Any
) -> None:
    _after_first_load(approvals, monkeypatch, lambda: approvals.claim(APPROVAL, claimed_by="cli"))
    with pytest.raises(ApprovalError) as exc:
        approvals.consume(APPROVAL)
    assert exc.value.code == "approval_conflict"
    assert approvals.load(APPROVAL)["status"] == "claimed"
    assert approvals.consume(APPROVAL)["status"] == "consumed"


def test_a_heartbeat_does_not_stop_the_same_run_finishing(
    approvals: LakeApprovalStore, monkeypatch: Any
) -> None:
    approvals.claim(APPROVAL, claimed_by="cli")
    later = datetime.now(UTC) + timedelta(seconds=30)
    ran = _after_first_load(
        approvals, monkeypatch, lambda: approvals.touch_heartbeat(APPROVAL, now=later)
    )
    assert approvals.consume(APPROVAL)["status"] == "consumed"
    assert ran
