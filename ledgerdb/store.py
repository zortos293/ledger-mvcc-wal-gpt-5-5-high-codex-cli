from __future__ import annotations

import json
import os
import struct
import tempfile
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, BinaryIO

try:
    import fcntl  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - exercised on Windows
    fcntl = None

try:
    import msvcrt  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - exercised on POSIX
    msvcrt = None


HEADER = struct.Struct(">II")
SNAPSHOT = "snapshot.json"
WAL = "wal.log"
LOCK = "lock"


class LockedError(Exception):
    pass


class RequestError(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


@dataclass
class Version:
    seq: int
    value: str | None


@dataclass
class Transaction:
    tx: int
    snapshot: int
    readonly: bool
    writes: dict[str, str | None] = field(default_factory=dict)


class DirectoryLock:
    def __init__(self, path: Path):
        self.path = path
        self.file: BinaryIO | None = None

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        file = self.path.open("a+b")
        try:
            if os.name == "nt":
                assert msvcrt is not None
                if file.seek(0, os.SEEK_END) == 0:
                    file.write(b"\0")
                    file.flush()
                file.seek(0)
                msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                assert fcntl is not None
                fcntl.flock(file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            file.close()
            raise LockedError() from exc
        self.file = file

    def release(self) -> None:
        if self.file is None:
            return
        try:
            if os.name == "nt":
                assert msvcrt is not None
                self.file.seek(0)
                msvcrt.locking(self.file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                assert fcntl is not None
                fcntl.flock(self.file.fileno(), fcntl.LOCK_UN)
        finally:
            self.file.close()
            self.file = None


class LedgerStore:
    def __init__(self, data_dir: Path, lock: DirectoryLock):
        self.data_dir = data_dir
        self.snapshot_path = data_dir / SNAPSHOT
        self.wal_path = data_dir / WAL
        self.lock = lock
        self.seq = 0
        self.versions: dict[str, list[Version]] = {}
        self.transactions: dict[int, Transaction] = {}
        self.next_tx = 1
        self.wal: BinaryIO | None = None

    @classmethod
    def open(cls, data_dir: str | os.PathLike[str]) -> "LedgerStore":
        path = Path(data_dir)
        path.mkdir(parents=True, exist_ok=True)
        lock = DirectoryLock(path / LOCK)
        lock.acquire()
        store = cls(path, lock)
        try:
            store._recover()
            store.wal = store.wal_path.open("ab")
            return store
        except Exception:
            lock.release()
            raise

    def close(self) -> None:
        if self.wal is not None:
            self.wal.close()
            self.wal = None
        self.lock.release()

    def begin(self, readonly: bool = False) -> tuple[int, int]:
        tx_id = self.next_tx
        self.next_tx += 1
        self.transactions[tx_id] = Transaction(tx=tx_id, snapshot=self.seq, readonly=readonly)
        return tx_id, self.seq

    def get(self, tx_id: int, key: str) -> str | None:
        tx = self._tx(tx_id)
        if key in tx.writes:
            return tx.writes[key]
        return self._visible_value(key, tx.snapshot)

    def put(self, tx_id: int, key: str, value: str) -> None:
        tx = self._tx(tx_id)
        if tx.readonly:
            raise RequestError("readonly_tx")
        tx.writes[key] = value

    def delete(self, tx_id: int, key: str) -> bool:
        tx = self._tx(tx_id)
        if tx.readonly:
            raise RequestError("readonly_tx")
        existed = self.get(tx_id, key) is not None
        tx.writes[key] = None
        return existed

    def scan(
        self, tx_id: int, start: str | None, end: str | None, limit: int
    ) -> list[dict[str, str]]:
        tx = self._tx(tx_id)
        keys = set(self.versions)
        keys.update(tx.writes)
        start_b = start.encode("utf-8") if start is not None else None
        end_b = end.encode("utf-8") if end is not None else None
        entries: list[dict[str, str]] = []

        for key in sorted(keys, key=lambda item: item.encode("utf-8")):
            key_b = key.encode("utf-8")
            if start_b is not None and key_b < start_b:
                continue
            if end_b is not None and key_b >= end_b:
                continue
            value = tx.writes[key] if key in tx.writes else self._visible_value(key, tx.snapshot)
            if value is None:
                continue
            entries.append({"key": key, "value": value})
            if len(entries) >= limit:
                break

        return entries

    def commit(self, tx_id: int) -> int:
        tx = self._tx(tx_id)
        self.transactions.pop(tx_id, None)
        if tx.readonly or not tx.writes:
            return self.seq

        for key in tx.writes:
            latest = self._latest_seq(key)
            if latest is not None and latest > tx.snapshot:
                raise RequestError("conflict")

        new_seq = self.seq + 1
        self._append_commit(new_seq, tx.writes)
        for key, value in tx.writes.items():
            self.versions.setdefault(key, []).append(Version(new_seq, value))
        self.seq = new_seq
        return self.seq

    def abort(self, tx_id: int) -> None:
        self._tx(tx_id)
        self.transactions.pop(tx_id, None)

    def checkpoint(self) -> tuple[int, int]:
        data = {
            key: versions[-1].value
            for key, versions in self.versions.items()
            if versions and versions[-1].value is not None
        }
        snapshot = {"seq": self.seq, "data": data}

        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{SNAPSHOT}.", suffix=".tmp", dir=str(self.data_dir), text=False
        )
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as tmp:
                encoded = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")).encode(
                    "utf-8"
                )
                tmp.write(encoded)
                tmp.write(b"\n")
                tmp.flush()
                os.fsync(tmp.fileno())
            os.replace(tmp_path, self.snapshot_path)
            _fsync_dir(self.data_dir)

            if self.wal is not None:
                self.wal.close()
                self.wal = None
            with self.wal_path.open("wb") as wal:
                wal.truncate(0)
                wal.flush()
                os.fsync(wal.fileno())
            self.wal = self.wal_path.open("ab")
            return self.seq, self.wal_bytes()
        finally:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass

    def stats(self) -> dict[str, int]:
        keys = sum(1 for versions in self.versions.values() if versions and versions[-1].value is not None)
        return {
            "seq": self.seq,
            "keys": keys,
            "open_tx": len(self.transactions),
            "wal_bytes": self.wal_bytes(),
            "snapshot_bytes": self.snapshot_bytes(),
        }

    def wal_bytes(self) -> int:
        try:
            return self.wal_path.stat().st_size
        except FileNotFoundError:
            return 0

    def snapshot_bytes(self) -> int:
        try:
            return self.snapshot_path.stat().st_size
        except FileNotFoundError:
            return 0

    def _recover(self) -> None:
        self._load_snapshot()
        valid_end = 0

        if not self.wal_path.exists():
            self.wal_path.touch()
            return

        with self.wal_path.open("rb") as wal:
            while True:
                pos = wal.tell()
                header = wal.read(HEADER.size)
                if not header:
                    valid_end = pos
                    break
                if len(header) < HEADER.size:
                    valid_end = pos
                    break
                length, checksum = HEADER.unpack(header)
                if length > 100 * 1024 * 1024:
                    valid_end = pos
                    break
                payload = wal.read(length)
                if len(payload) != length:
                    valid_end = pos
                    break
                if zlib.crc32(payload) & 0xFFFFFFFF != checksum:
                    valid_end = pos
                    break

                valid_end = wal.tell()
                record = json.loads(payload.decode("utf-8"))
                self._apply_recovered_record(record)

        with self.wal_path.open("r+b") as wal:
            wal.truncate(valid_end)
            wal.flush()
            os.fsync(wal.fileno())

    def _load_snapshot(self) -> None:
        if not self.snapshot_path.exists():
            return
        with self.snapshot_path.open("rb") as file:
            snapshot = json.loads(file.read().decode("utf-8"))
        seq = snapshot.get("seq")
        data = snapshot.get("data")
        if type(seq) is not int or not isinstance(data, dict):
            raise ValueError("invalid snapshot")
        self.seq = seq
        self.versions.clear()
        for key, value in data.items():
            if not isinstance(key, str) or not isinstance(value, str):
                raise ValueError("invalid snapshot")
            self.versions[key] = [Version(seq, value)]

    def _apply_recovered_record(self, record: Any) -> None:
        if not isinstance(record, dict):
            raise ValueError("invalid wal record")
        seq = record.get("seq")
        writes = record.get("writes")
        if type(seq) is not int or not isinstance(writes, dict):
            raise ValueError("invalid wal record")
        if seq <= self.seq:
            return
        if seq != self.seq + 1:
            raise ValueError("non-contiguous wal sequence")
        for key, value in writes.items():
            if not isinstance(key, str) or not (isinstance(value, str) or value is None):
                raise ValueError("invalid wal record")
            self.versions.setdefault(key, []).append(Version(seq, value))
        self.seq = seq

    def _append_commit(self, seq: int, writes: dict[str, str | None]) -> None:
        if self.wal is None:
            raise RuntimeError("store closed")
        record = {"seq": seq, "writes": writes}
        payload = json.dumps(record, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode(
            "utf-8"
        )
        checksum = zlib.crc32(payload) & 0xFFFFFFFF
        self.wal.write(HEADER.pack(len(payload), checksum))
        self.wal.write(payload)
        self.wal.flush()
        os.fsync(self.wal.fileno())

    def _tx(self, tx_id: int) -> Transaction:
        tx = self.transactions.get(tx_id)
        if tx is None:
            raise RequestError("no_such_tx")
        return tx

    def _visible_value(self, key: str, snapshot: int) -> str | None:
        versions = self.versions.get(key)
        if not versions:
            return None
        for version in reversed(versions):
            if version.seq <= snapshot:
                return version.value
        return None

    def _latest_seq(self, key: str) -> int | None:
        versions = self.versions.get(key)
        if not versions:
            return None
        return versions[-1].seq


def _fsync_dir(path: Path) -> None:
    if os.name == "nt":
        return
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
