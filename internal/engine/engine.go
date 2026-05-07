package engine

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"mini-sql-storage-engine/internal/btree"
	"mini-sql-storage-engine/internal/storage"
	"mini-sql-storage-engine/internal/txn"
	"mini-sql-storage-engine/internal/wal"
)

type Version struct {
	Key      int
	Value    string
	TxnID    uint64
	CommitTS uint64
	Offset   int64
}

type Row struct {
	Key   int
	Value string
}

type Engine struct {
	mu       sync.RWMutex
	dir      string
	store    *storage.Store
	log      *wal.Log
	index    *btree.Tree
	txns     *txn.Manager
	versions map[int][]Version
	applied  map[string]bool
}

func Open(path string) (*Engine, error) {
	records, err := storage.Load(path)
	if err != nil {
		return nil, err
	}
	replay, walMaxCommitTS, err := wal.Recover(path)
	if err != nil {
		return nil, err
	}
	store, err := storage.Open(path)
	if err != nil {
		return nil, err
	}
	log, err := wal.Open(path)
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	index, err := btree.Load(path, 4)
	if err != nil {
		_ = store.Close()
		_ = log.Close()
		return nil, err
	}

	e := &Engine{
		dir:      path,
		store:    store,
		log:      log,
		index:    index,
		versions: map[int][]Version{},
		applied:  map[string]bool{},
	}
	var maxCommitTS uint64
	for _, r := range records {
		e.addVersionLocked(Version{Key: r.Key, Value: r.Value, TxnID: r.TxnID, CommitTS: r.CommitTS, Offset: r.Offset})
		e.applied[appliedKey(r.TxnID, r.Key)] = true
		if r.CommitTS > maxCommitTS {
			maxCommitTS = r.CommitTS
		}
	}
	if walMaxCommitTS > maxCommitTS {
		maxCommitTS = walMaxCommitTS
	}
	e.txns = txn.NewManager(maxCommitTS)

	// WAL recovery installs committed transactions that reached the log but
	// may not have reached records.jsonl before a crash. Already-applied
	// (txnID, key) pairs are skipped so reopening the same directory is
	// idempotent.
	for _, tx := range replay {
		e.txns.Observe(tx.TxnID, tx.CommitTS)
		for _, wr := range tx.Writes {
			key := appliedKey(tx.TxnID, wr.Key)
			if e.applied[key] {
				continue
			}
			offset, err := e.store.Append(storage.Record{Key: wr.Key, Value: wr.Value, TxnID: tx.TxnID, CommitTS: tx.CommitTS})
			if err != nil {
				_ = e.Close()
				return nil, err
			}
			e.addVersionLocked(Version{Key: wr.Key, Value: wr.Value, TxnID: tx.TxnID, CommitTS: tx.CommitTS, Offset: offset})
			e.applied[key] = true
		}
	}
	if err := e.index.Save(path); err != nil {
		_ = e.Close()
		return nil, err
	}
	return e, nil
}

func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	var err error
	if e.index != nil {
		err = errors.Join(err, e.index.Save(e.dir))
	}
	if e.store != nil {
		err = errors.Join(err, e.store.Close())
	}
	if e.log != nil {
		err = errors.Join(err, e.log.Close())
	}
	return err
}

func (e *Engine) Begin() (*txn.Txn, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	t := e.txns.Begin()
	if err := e.log.Append(wal.Record{Type: wal.Begin, TxnID: t.ID}); err != nil {
		return nil, err
	}
	return t, nil
}

func (e *Engine) Put(t *txn.Txn, key int, value string) error {
	if err := ensureOpen(t); err != nil {
		return err
	}
	if err := e.log.Append(wal.Record{Type: wal.Put, TxnID: t.ID, Key: key, Value: value}); err != nil {
		return err
	}
	t.Writes[key] = value
	return nil
}

func (e *Engine) Get(t *txn.Txn, key int) (string, bool, error) {
	if err := ensureOpen(t); err != nil {
		return "", false, err
	}
	if v, ok := t.Writes[key]; ok {
		return v, true, nil
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	v, ok := e.visibleLocked(key, t.Snapshot)
	return v, ok, nil
}

func (e *Engine) Scan(t *txn.Txn, start, end int) ([]Row, error) {
	if err := ensureOpen(t); err != nil {
		return nil, err
	}
	e.mu.RLock()
	keys := map[int]bool{}
	for _, ent := range e.index.RangeScan(start, end) {
		keys[ent.Key] = true
	}
	for key := range t.Writes {
		if key >= start && key <= end {
			keys[key] = true
		}
	}
	var sorted []int
	for key := range keys {
		sorted = append(sorted, key)
	}
	sort.Ints(sorted)
	var rows []Row
	for _, key := range sorted {
		if v, ok := t.Writes[key]; ok {
			rows = append(rows, Row{Key: key, Value: v})
			continue
		}
		if v, ok := e.visibleLocked(key, t.Snapshot); ok {
			rows = append(rows, Row{Key: key, Value: v})
		}
	}
	e.mu.RUnlock()
	return rows, nil
}

func (e *Engine) Commit(t *txn.Txn) error {
	if err := ensureOpen(t); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	commitTS := e.txns.NextCommitTS()
	if err := e.log.Append(wal.Record{Type: wal.Commit, TxnID: t.ID, CommitTS: commitTS}); err != nil {
		return err
	}
	for key, value := range t.Writes {
		offset, err := e.store.Append(storage.Record{Key: key, Value: value, TxnID: t.ID, CommitTS: commitTS})
		if err != nil {
			return err
		}
		e.addVersionLocked(Version{Key: key, Value: value, TxnID: t.ID, CommitTS: commitTS, Offset: offset})
		e.applied[appliedKey(t.ID, key)] = true
	}
	t.Closed = true
	return e.index.Save(e.dir)
}

func (e *Engine) Rollback(t *txn.Txn) error {
	if err := ensureOpen(t); err != nil {
		return err
	}
	t.Closed = true
	return e.log.Append(wal.Record{Type: wal.Rollback, TxnID: t.ID})
}

func (e *Engine) addVersionLocked(v Version) {
	e.versions[v.Key] = append(e.versions[v.Key], v)
	sort.Slice(e.versions[v.Key], func(i, j int) bool {
		return e.versions[v.Key][i].CommitTS < e.versions[v.Key][j].CommitTS
	})
	e.index.Insert(v.Key, v.Offset)
}

func (e *Engine) visibleLocked(key int, snapshot uint64) (string, bool) {
	versions := e.versions[key]
	for i := len(versions) - 1; i >= 0; i-- {
		v := versions[i]
		// MVCC visibility rule: a reader sees the newest committed version
		// whose commit timestamp is not newer than the transaction snapshot.
		// Uncommitted writes live only in their owner's transaction buffer.
		if v.CommitTS <= snapshot {
			return v.Value, true
		}
	}
	return "", false
}

func ensureOpen(t *txn.Txn) error {
	if t == nil {
		return errors.New("nil transaction")
	}
	if t.Closed {
		return errors.New("transaction already closed")
	}
	return nil
}

func appliedKey(txnID uint64, key int) string {
	return fmt.Sprintf("%d/%d", txnID, key)
}
