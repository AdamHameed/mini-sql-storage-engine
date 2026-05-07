# Mini SQL Storage Engine

A minimum but credible SQL-style storage engine in Go. It is a toy project, not
a production database, but it implements real storage-engine concepts:

- persisted append-only records under `./data`
- a persisted B+ tree primary-key index
- point lookups and sorted range scans
- MVCC-style transaction snapshots
- concurrent readers and writers protected by mutexes
- write-ahead logging and startup recovery

The engine stores one logical table shape: `int primary key -> string payload`.
There is no SQL parser yet; callers use a compact SQL-like API.

## Architecture

```mermaid
flowchart TD
    CLI[cmd/minisql demo] --> Engine[internal/engine API]
    Engine --> Txn[internal/txn<br/>txn ids + snapshots]
    Engine --> WAL[internal/wal<br/>wal.jsonl]
    Engine --> Store[internal/storage<br/>records.jsonl]
    Engine --> Index[internal/btree<br/>index.json]
    WAL --> Recovery[Startup recovery]
    Recovery --> Store
    Recovery --> Index
```

Text view:

```text
Put(txn, key, value)
  -> append PUT to wal.jsonl
  -> store in the transaction write set

Commit(txn)
  -> allocate commit timestamp
  -> append COMMIT to wal.jsonl
  -> append committed versions to records.jsonl
  -> update and persist B+ tree index.json

Open(path)
  -> load committed record versions
  -> scan WAL
  -> replay committed WAL transactions not already in records.jsonl
  -> ignore rolled-back or incomplete transactions
```

## Supported API

```go
db, _ := engine.Open("./data")
defer db.Close()

tx, _ := db.Begin()
_ = db.Put(tx, 1, "alice")
_ = db.Commit(tx)

readTx, _ := db.Begin()
value, ok, _ := db.Get(readTx, 1)
rows, _ := db.Scan(readTx, 1, 10)
_ = db.Rollback(readTx)
```

Core methods:

- `Open(path)` creates or opens a database directory.
- `Begin()` returns a transaction with a stable snapshot timestamp.
- `Put(txn, key, value)` writes to the transaction's private write set and WAL.
- `Get(txn, key)` returns the transaction's own write or the visible committed version.
- `Scan(txn, start, end)` returns sorted rows in key order.
- `Commit(txn)` makes writes durable and visible to future transactions.
- `Rollback(txn)` drops the write set and records rollback in the WAL.

## B+ Tree

`internal/btree` implements a small B+ tree with real node splits. Internal
nodes hold separator keys; leaf nodes hold key/value pairs and are linked for
range scans. `Insert`, `Get`, and `RangeScan` are covered by tests for:

- many inserts across multiple splits
- missing keys
- range boundaries
- sorted scan results
- updating an existing key
- save and reload from `index.json`

## MVCC

Each transaction gets a snapshot timestamp when it begins. Each committed record
version stores `txnID` and `commitTS`.

Visibility rules:

- a transaction sees its own uncommitted writes
- other transactions do not see uncommitted writes
- an older reader keeps seeing the newest version committed at its snapshot
- a new reader sees later committed versions

This is intentionally simple MVCC: there are no deletes, no compaction, and no
write-write conflict detection.

## WAL And Recovery

`wal.jsonl` is a JSON-lines log with records like:

```text
BEGIN    {txn_id}
PUT      {txn_id, key, value}
COMMIT   {txn_id, commit_ts}
ROLLBACK {txn_id}
```

Recovery scans the WAL on startup. It replays only transactions with a `COMMIT`
record, skips transactions with `ROLLBACK`, and ignores incomplete transactions
that have writes but no commit. Replay is idempotent because applied `(txnID,
key)` pairs are detected from `records.jsonl`.

If a transaction writes the same key multiple times before commit, recovery uses
the last write for that key, matching the in-memory transaction write set.

## Concurrency

The engine uses a straightforward concurrency strategy:

- `Engine` uses `sync.RWMutex` around shared versions and index state.
- storage and WAL files serialize appends with `sync.Mutex`.
- transaction ID and commit timestamp allocation are mutex-protected.

Concurrent readers can run together. Commits take the write lock while durable
versions and the B+ tree are updated.

## Run Tests

```bash
go test ./...
```

Optional race check:

```bash
go test -race ./...
```

## Run Demo

```bash
go run ./cmd/minisql
```

Example output:

```text
point lookup key=3 ok=true value="user-03"
range scan 2..5: [{2 user-02} {3 user-03} {4 user-04} {5 user-05}]
mvcc before writer commit key=3 value="user-03"
mvcc old reader after commit key=3 value="user-03"
mvcc fresh reader key=3 value="user-03-updated"
reader 0 saw 8 rows
reader 1 saw 8 rows
reader 2 saw 8 rows
writer committed key=9
after reopen: [{1 user-01} {2 user-02} {3 user-03-updated} {4 user-04} {5 user-05} {6 user-06} {7 user-07} {8 user-08} {9 user-09}]
```

Goroutine line ordering can vary. Concurrent readers may see either the state
before or after the concurrent writer depending on when their transaction begins.

## Limitations

- one logical table only
- no SQL parser or schema catalog
- no deletes, secondary indexes, compaction, or vacuuming
- JSON-lines files instead of binary pages
- full-file JSON persistence for the B+ tree
- no buffer pool or page cache
- no strict serializable isolation or write conflict detection
