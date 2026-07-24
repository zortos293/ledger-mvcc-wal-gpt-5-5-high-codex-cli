from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any

from .store import LedgerStore, LockedError, RequestError


KNOWN_OPS = {
    "begin",
    "get",
    "put",
    "delete",
    "scan",
    "commit",
    "abort",
    "checkpoint",
    "stats",
    "crash",
    "close",
}


def _emit(obj: dict[str, Any]) -> None:
    print(json.dumps(obj, ensure_ascii=False, separators=(",", ":")), flush=True)


def _error(code: str) -> dict[str, Any]:
    return {"ok": False, "error": code}


def handle_request(store: LedgerStore, request: Any) -> tuple[dict[str, Any] | None, bool]:
    if not isinstance(request, dict):
        return _error("invalid_request"), False

    op = request.get("op")
    if not isinstance(op, str):
        return _error("invalid_request"), False
    if op not in KNOWN_OPS:
        return _error("unknown_op"), False

    if op == "crash":
        os._exit(99)

    try:
        if op == "begin":
            readonly = request.get("readonly", False)
            if not isinstance(readonly, bool):
                raise RequestError("invalid_request")
            tx, snapshot = store.begin(readonly=readonly)
            return {"ok": True, "tx": tx, "snapshot": snapshot}, False

        if op == "get":
            value = store.get(_tx(request), _key(request, "key"))
            return {"ok": True, "value": value}, False

        if op == "put":
            store.put(_tx(request), _key(request, "key"), _value(request))
            return {"ok": True}, False

        if op == "delete":
            existed = store.delete(_tx(request), _key(request, "key"))
            return {"ok": True, "existed": existed}, False

        if op == "scan":
            entries = store.scan(
                _tx(request),
                _bound_key(request, "start"),
                _bound_key(request, "end"),
                _limit(request),
            )
            return {"ok": True, "entries": entries}, False

        if op == "commit":
            seq = store.commit(_tx(request))
            return {"ok": True, "seq": seq}, False

        if op == "abort":
            store.abort(_tx(request))
            return {"ok": True}, False

        if op == "checkpoint":
            seq, wal_bytes = store.checkpoint()
            return {"ok": True, "seq": seq, "wal_bytes": wal_bytes}, False

        if op == "stats":
            return {"ok": True, **store.stats()}, False

        if op == "close":
            return {"ok": True}, True
    except RequestError as exc:
        return _error(exc.code), False

    return _error("unknown_op"), False


def _tx(request: dict[str, Any]) -> int:
    tx = request.get("tx")
    if type(tx) is not int:
        raise RequestError("invalid_request")
    return tx


def _key(request: dict[str, Any], name: str) -> str:
    if name not in request:
        raise RequestError("invalid_request")
    key = request[name]
    if not isinstance(key, str) or key == "" or len(key.encode("utf-8")) > 512:
        raise RequestError("invalid_key")
    return key


def _bound_key(request: dict[str, Any], name: str) -> str | None:
    if name not in request or request[name] is None:
        return None
    return _key(request, name)


def _value(request: dict[str, Any]) -> str:
    if "value" not in request:
        raise RequestError("invalid_request")
    value = request["value"]
    if not isinstance(value, str) or len(value.encode("utf-8")) > 65536:
        raise RequestError("invalid_value")
    return value


def _limit(request: dict[str, Any]) -> int:
    limit = request.get("limit", 1000)
    if type(limit) is not int or not 1 <= limit <= 10000:
        raise RequestError("invalid_request")
    return limit


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ledgerdb")
    parser.add_argument("--data", required=True)
    args = parser.parse_args(argv)

    try:
        store = LedgerStore.open(args.data)
    except LockedError:
        _emit(_error("locked"))
        return 2
    except Exception as exc:
        print(f"ledgerdb: failed to open store: {exc}", file=sys.stderr, flush=True)
        return 1

    _emit({"ok": True, "op": "ready", "seq": store.seq})

    exit_code = 0
    try:
        for line in sys.stdin:
            try:
                request = json.loads(line)
            except json.JSONDecodeError:
                _emit(_error("invalid_request"))
                continue

            response, should_close = handle_request(store, request)
            if response is not None:
                _emit(response)
            if should_close:
                break
    finally:
        store.close()

    return exit_code
