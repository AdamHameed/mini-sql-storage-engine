# Mini SQL Storage Engine

A small SQL-style storage engine in Go. It is intentionally a toy, but it
implements the core pieces you would expect to discuss in a storage-engine
resume project:

- append-only persisted records under `./data`
- a persisted B+ tree primary-key index
- point lookup and sorted range scan
- MVCC-style transaction snapshots
- concurrent readers and writers
- write-ahead logging with startup recovery

The API stores one default table shape: `int primary key -> string payload`.
There is no SQL parser; the engine exposes a compact SQL-like API instead.

## Run

```bash
go test ./...
go run ./cmd/minisql
```

Example demo output:

```text
point lookup key=3 ok=true value="user-03"
range scan 2..5: [{2 user-02} {3 user-03} {4 user-04} {5 user-05}]
reader 0 saw 8 rows
reader 1 saw 8 rows
reader 2 saw 8 rows
writer committed key=9
after reopen: [{1 user-01} {2 user-02} {3 user-03} {4 user-04} {5 user-05} {6 user-06} {7 user-07} {8 user-08} {9 user-09}]
```

Reader line ordering may vary because the demo includes goroutines.

## Layout

- `cmd/minisql/main.go`: runnable demo
- `internal/engine`: public engine API and layer coordination
- `internal/storage`: append-only record persistence
- `internal/btree`: in-memory B+ tree with JSON persistence
- `internal/txn`: transaction IDs and commit timestamp management
- `internal/wal`: JSON-lines write-ahead log and recovery scan

## API

```go
db, _ := engine.Open("./data")
tx, _ := db.Begin()
_ = db.Put(tx, 1, "alice")
_ = db.Commit(tx)

readTx, _ := db.Begin()
value, ok, _ := db.Get(readTx, 1)
rows, _ := db.Scan(readTx, 1, 10)
```

## Architecture

Writes first append `PUT` records to `wal.jsonl`. Commit appends a `COMMIT`
record and then appends durable versions to `records.jsonl`. On startup,
recovery scans the WAL, replays transactions with a commit record, and ignores
transactions without one. Replay is idempotent for this toy engine because
applied `(txnID, key)` pairs are detected from the record file.

Records are append-only versions:

```text
key, value, txnID, commitTS
```

The B+ tree maps each key to the latest committed record offset. MVCC reads use
the index to enumerate candidate keys for scans, then choose the newest version
whose commit timestamp is less than or equal to the transaction snapshot.
Uncommitted writes live only in the writer's transaction buffer, so other
transactions cannot observe them.

The B+ tree uses a small configurable order. Leaf splits copy the first key of
the new right leaf into the parent, while values remain in leaves. Leaf links
make range scans sorted and straightforward. The tree is persisted to
`index.json` and rebuilt with leaf links when reopened.

Concurrency is handled with mutexes:

- engine state uses an `RWMutex`
- record and WAL files serialize appends
- transaction timestamp allocation is protected by a mutex

Concurrent readers can run together, while commits take the write lock while
installing new versions and saving the index.

## Simplifications

- one logical table only
- no SQL parser, schema catalog, deletes, compaction, page cache, or buffer pool
- JSON-lines files instead of binary pages
- index persistence is full-file JSON rewrite on commit
- rollback only marks the WAL and drops the in-memory write buffer
- no conflict detection beyond snapshot visibility

These choices keep the implementation compact enough to read in one sitting
while still demonstrating the main mechanics.
