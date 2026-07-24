# ledgerdb

`ledgerdb` is an embedded transactional key-value store with snapshot-isolated transactions,
a checksummed write-ahead log, checkpoint snapshots, and a newline-delimited JSON protocol.

## Run

```bash
python -m ledgerdb --data ./data
```

On successful startup it prints:

```json
{"ok":true,"op":"ready","seq":0}
```

Send one JSON request per line on stdin. The process writes exactly one JSON response line per
request on stdout, flushed immediately. Diagnostics, if any, go to stderr.

## Data Directory

The data directory is created automatically and contains:

- `wal.log`: length-prefixed, CRC32-checksummed commit records.
- `snapshot.json`: the latest checkpoint snapshot.
- `lock`: an OS file lock used to keep one live writer per data directory.
- Temporary checkpoint files may appear briefly during checkpoint creation.

Recovery loads `snapshot.json`, replays valid WAL records after that snapshot, truncates any torn or
checksummed-invalid trailing WAL bytes, then accepts new writes.

## Tests

```bash
pytest -q
```

The runtime uses only the Python standard library. `pytest` is only needed for the test suite.
