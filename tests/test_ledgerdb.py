from __future__ import annotations

import json
import os
import struct
import subprocess
import sys
import time
import zlib
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]


class Proc:
    def __init__(self, data: Path):
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "ledgerdb", "--data", str(data)],
            cwd=ROOT,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        self.ready = self.read()

    def read(self) -> dict:
        assert self.proc.stdout is not None
        line = self.proc.stdout.readline()
        assert line, self.proc.stderr.read() if self.proc.stderr else ""
        return json.loads(line)

    def send(self, request: dict | str) -> dict:
        assert self.proc.stdin is not None
        line = request if isinstance(request, str) else json.dumps(request, ensure_ascii=False)
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()
        return self.read()

    def close(self) -> None:
        if self.proc.poll() is None:
            try:
                assert self.proc.stdin is not None
                self.proc.stdin.write(json.dumps({"op": "close"}) + "\n")
                self.proc.stdin.flush()
                self.read()
            except (BrokenPipeError, AssertionError):
                pass
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=5)

    def kill(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=5)


@pytest.fixture
def db(tmp_path: Path):
    proc = Proc(tmp_path)
    assert proc.ready == {"ok": True, "op": "ready", "seq": 0}
    try:
        yield proc
    finally:
        proc.close()


def begin(proc: Proc, readonly: bool = False) -> int:
    req = {"op": "begin"}
    if readonly:
        req["readonly"] = True
    response = proc.send(req)
    assert response["ok"] is True
    return response["tx"]


def put_commit(proc: Proc, key: str, value: str) -> int:
    tx = begin(proc)
    assert proc.send({"op": "put", "tx": tx, "key": key, "value": value}) == {"ok": True}
    response = proc.send({"op": "commit", "tx": tx})
    assert response["ok"] is True
    return response["seq"]


def get_value(proc: Proc, key: str):
    tx = begin(proc, readonly=True)
    response = proc.send({"op": "get", "tx": tx, "key": key})
    proc.send({"op": "abort", "tx": tx})
    return response["value"]


def test_protocol_errors_and_pipelining(tmp_path: Path):
    proc = Proc(tmp_path)
    try:
        assert proc.ready["ok"] is True
        assert proc.proc.stdin is not None
        proc.proc.stdin.write('{"op":"stats"}\n')
        proc.proc.stdin.write("{bad json\n")
        proc.proc.stdin.write('{"op":"wat"}\n')
        proc.proc.stdin.write('{"op":"get","tx":999,"key":"a"}\n')
        proc.proc.stdin.flush()
        assert proc.read()["ok"] is True
        assert proc.read() == {"ok": False, "error": "invalid_request"}
        assert proc.read() == {"ok": False, "error": "unknown_op"}
        assert proc.read() == {"ok": False, "error": "no_such_tx"}

        tx = begin(proc)
        assert proc.send({"op": "get", "tx": tx, "key": ""}) == {
            "ok": False,
            "error": "invalid_key",
        }
        assert proc.send({"op": "get", "tx": tx, "key": "x" * 513}) == {
            "ok": False,
            "error": "invalid_key",
        }
        assert proc.send({"op": "put", "tx": tx, "key": "x", "value": "y" * 65537}) == {
            "ok": False,
            "error": "invalid_value",
        }
        for limit in (0, 10001, 1.5, True):
            assert proc.send({"op": "scan", "tx": tx, "limit": limit}) == {
                "ok": False,
                "error": "invalid_request",
            }
    finally:
        proc.close()


def test_snapshot_isolation_own_writes_abort_and_readonly(db: Proc):
    assert put_commit(db, "a", "old") == 1
    tx1 = begin(db)
    assert db.send({"op": "get", "tx": tx1, "key": "a"})["value"] == "old"
    assert put_commit(db, "a", "new") == 2
    assert db.send({"op": "get", "tx": tx1, "key": "a"})["value"] == "old"
    assert db.send({"op": "put", "tx": tx1, "key": "b", "value": "mine"}) == {"ok": True}
    assert db.send({"op": "get", "tx": tx1, "key": "b"})["value"] == "mine"
    assert db.send({"op": "abort", "tx": tx1}) == {"ok": True}
    assert get_value(db, "b") is None

    ro = begin(db, readonly=True)
    assert db.send({"op": "put", "tx": ro, "key": "c", "value": "v"}) == {
        "ok": False,
        "error": "readonly_tx",
    }
    assert db.send({"op": "commit", "tx": ro}) == {"ok": True, "seq": 2}


def test_conflicts_disjoint_delete_and_write_skew(db: Proc):
    t1 = begin(db)
    t2 = begin(db)
    assert db.send({"op": "put", "tx": t1, "key": "same", "value": "one"}) == {"ok": True}
    assert db.send({"op": "put", "tx": t2, "key": "same", "value": "two"}) == {"ok": True}
    results = [db.send({"op": "commit", "tx": t1}), db.send({"op": "commit", "tx": t2})]
    assert sorted(r.get("error", "ok") for r in results) == ["conflict", "ok"]

    t3 = begin(db)
    t4 = begin(db)
    db.send({"op": "put", "tx": t3, "key": "x", "value": "1"})
    db.send({"op": "put", "tx": t4, "key": "y", "value": "2"})
    assert db.send({"op": "commit", "tx": t3})["ok"] is True
    assert db.send({"op": "commit", "tx": t4})["ok"] is True

    put_commit(db, "del", "old")
    t5 = begin(db)
    t6 = begin(db)
    db.send({"op": "delete", "tx": t5, "key": "del"})
    db.send({"op": "put", "tx": t6, "key": "del", "value": "new"})
    assert db.send({"op": "commit", "tx": t5})["ok"] is True
    assert db.send({"op": "commit", "tx": t6}) == {"ok": False, "error": "conflict"}

    put_commit(db, "doctor:a", "on")
    put_commit(db, "doctor:b", "on")
    t7 = begin(db)
    t8 = begin(db)
    assert db.send({"op": "get", "tx": t7, "key": "doctor:b"})["value"] == "on"
    assert db.send({"op": "get", "tx": t8, "key": "doctor:a"})["value"] == "on"
    db.send({"op": "put", "tx": t7, "key": "doctor:a", "value": "off"})
    db.send({"op": "put", "tx": t8, "key": "doctor:b", "value": "off"})
    assert db.send({"op": "commit", "tx": t7})["ok"] is True
    assert db.send({"op": "commit", "tx": t8})["ok"] is True


def test_scan_order_bounds_limit_tombstones_and_snapshot(db: Proc):
    for key in ["b", "A", "ä", "a", "Á"]:
        put_commit(db, key, key.upper())
    snap = begin(db)
    put_commit(db, "aa", "AA")

    response = db.send({"op": "scan", "tx": snap, "limit": 10})
    assert [entry["key"] for entry in response["entries"]] == sorted(
        ["b", "A", "ä", "a", "Á"], key=lambda k: k.encode("utf-8")
    )
    assert "aa" not in [entry["key"] for entry in response["entries"]]

    tx = begin(db)
    response = db.send({"op": "scan", "tx": tx, "start": "a", "end": "ä", "limit": 2})
    assert [entry["key"] for entry in response["entries"]] == ["a", "aa"]
    assert len(response["entries"]) == 2

    assert db.send({"op": "delete", "tx": tx, "key": "aa"})["existed"] is True
    response = db.send({"op": "scan", "tx": tx, "start": "a", "end": None, "limit": 10})
    assert "aa" not in [entry["key"] for entry in response["entries"]]


def test_durability_crash_and_uncommitted_absent(tmp_path: Path):
    proc = Proc(tmp_path)
    assert put_commit(proc, "durable", "yes") == 1
    tx = begin(proc)
    proc.send({"op": "put", "tx": tx, "key": "temp", "value": "no"})
    assert proc.proc.stdin is not None
    proc.proc.stdin.write(json.dumps({"op": "crash"}) + "\n")
    proc.proc.stdin.flush()
    proc.proc.wait(timeout=5)

    reopened = Proc(tmp_path)
    try:
        assert reopened.ready == {"ok": True, "op": "ready", "seq": 1}
        assert get_value(reopened, "durable") == "yes"
        assert get_value(reopened, "temp") is None
    finally:
        reopened.close()


def test_recovery_discards_garbage_and_truncated_records(tmp_path: Path):
    proc = Proc(tmp_path)
    try:
        put_commit(proc, "a", "1")
        put_commit(proc, "b", "2")
    finally:
        proc.close()

    with (tmp_path / "wal.log").open("ab") as wal:
        wal.write(b"garbage")

    proc = Proc(tmp_path)
    try:
        assert proc.ready["seq"] == 2
        assert get_value(proc, "a") == "1"
        assert put_commit(proc, "c", "3") == 3
    finally:
        proc.close()

    payload = json.dumps({"seq": 4, "writes": {"d": "4"}}, separators=(",", ":")).encode()
    record = struct.pack(">II", len(payload), zlib.crc32(payload) & 0xFFFFFFFF) + payload
    with (tmp_path / "wal.log").open("ab") as wal:
        wal.write(record[:5])

    proc = Proc(tmp_path)
    try:
        assert proc.ready["seq"] == 3
        assert get_value(proc, "c") == "3"
        assert put_commit(proc, "e", "5") == 4
    finally:
        proc.close()

    proc = Proc(tmp_path)
    try:
        assert proc.ready["seq"] == 4
        assert get_value(proc, "e") == "5"
    finally:
        proc.close()


def test_checkpoint_shrinks_wal_and_recovers_after_crash(tmp_path: Path):
    proc = Proc(tmp_path)
    try:
        for i in range(20):
            put_commit(proc, f"k{i}", f"v{i}")
        before = proc.send({"op": "stats"})["wal_bytes"]
        response = proc.send({"op": "checkpoint"})
        assert response["ok"] is True
        assert response["wal_bytes"] < before
        assert get_value(proc, "k5") == "v5"
        assert proc.proc.stdin is not None
        proc.proc.stdin.write(json.dumps({"op": "crash"}) + "\n")
        proc.proc.stdin.flush()
        proc.proc.wait(timeout=5)
    finally:
        proc.kill()

    reopened = Proc(tmp_path)
    try:
        assert reopened.ready["seq"] == 20
        assert get_value(reopened, "k19") == "v19"
    finally:
        reopened.close()


def test_locking(tmp_path: Path):
    first = Proc(tmp_path)
    try:
        second = subprocess.Popen(
            [sys.executable, "-m", "ledgerdb", "--data", str(tmp_path)],
            cwd=ROOT,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
        )
        line = second.stdout.readline()  # type: ignore[union-attr]
        assert json.loads(line) == {"ok": False, "error": "locked"}
        assert second.wait(timeout=5) == 2
    finally:
        first.kill()

    deadline = time.time() + 5
    third = None
    while time.time() < deadline:
        third = Proc(tmp_path)
        if third.ready["ok"] is True:
            break
    assert third is not None
    third.close()
