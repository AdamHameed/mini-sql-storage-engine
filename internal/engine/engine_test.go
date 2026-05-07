package engine

import (
	"fmt"
	"reflect"
	"sync"
	"testing"

	"mini-sql-storage-engine/internal/wal"
)

func TestMVCCSnapshotIsolation(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	writer, _ := db.Begin()
	if err := db.Put(writer, 1, "alpha"); err != nil {
		t.Fatal(err)
	}

	readerBeforeCommit, _ := db.Begin()
	if _, ok, err := db.Get(readerBeforeCommit, 1); err != nil || ok {
		t.Fatalf("uncommitted write visible: ok=%v err=%v", ok, err)
	}

	if err := db.Commit(writer); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := db.Get(readerBeforeCommit, 1); err != nil || ok {
		t.Fatalf("old snapshot saw new commit: ok=%v err=%v", ok, err)
	}

	readerAfterCommit, _ := db.Begin()
	got, ok, err := db.Get(readerAfterCommit, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != "alpha" {
		t.Fatalf("new snapshot got %q ok=%v", got, ok)
	}
}

func TestTransactionSeesOwnWrites(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	tx, _ := db.Begin()
	if err := db.Put(tx, 7, "self-visible"); err != nil {
		t.Fatal(err)
	}
	got, ok, err := db.Get(tx, 7)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != "self-visible" {
		t.Fatalf("own write got %q ok=%v", got, ok)
	}
	rows, err := db.Scan(tx, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rows, []Row{{Key: 7, Value: "self-visible"}}) {
		t.Fatalf("scan did not include own write: %v", rows)
	}
}

func TestReaderSnapshotSeesOldVersionAfterUpdateCommit(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	seed, _ := db.Begin()
	_ = db.Put(seed, 1, "v1")
	if err := db.Commit(seed); err != nil {
		t.Fatal(err)
	}

	reader, _ := db.Begin()
	writer, _ := db.Begin()
	_ = db.Put(writer, 1, "v2")
	if err := db.Commit(writer); err != nil {
		t.Fatal(err)
	}

	got, ok, err := db.Get(reader, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != "v1" {
		t.Fatalf("old snapshot got %q ok=%v want v1", got, ok)
	}

	fresh, _ := db.Begin()
	got, ok, err = db.Get(fresh, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != "v2" {
		t.Fatalf("fresh snapshot got %q ok=%v want v2", got, ok)
	}
}

func TestConcurrentReadersAndWriters(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	seed, _ := db.Begin()
	for i := 1; i <= 20; i++ {
		if err := db.Put(seed, i, fmt.Sprintf("seed-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Commit(seed); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			txn, _ := db.Begin()
			rows, err := db.Scan(txn, 1, 100)
			if err != nil {
				errs <- err
				return
			}
			if len(rows) < 20 {
				errs <- fmt.Errorf("reader %d saw too few rows: %d", id, len(rows))
			}
			_ = db.Rollback(txn)
		}(i)
	}
	for i := 21; i <= 28; i++ {
		wg.Add(1)
		go func(key int) {
			defer wg.Done()
			txn, _ := db.Begin()
			if err := db.Put(txn, key, fmt.Sprintf("writer-%d", key)); err != nil {
				errs <- err
				return
			}
			if err := db.Commit(txn); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}

	txn, _ := db.Begin()
	rows, err := db.Scan(txn, 1, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 28 {
		t.Fatalf("got %d rows want 28", len(rows))
	}
}

func TestWALRecoveryAndUncommittedIgnored(t *testing.T) {
	dir := t.TempDir()
	log, err := wal.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := log.Append(wal.Record{Type: wal.Begin, TxnID: 100}); err != nil {
		t.Fatal(err)
	}
	if err := log.Append(wal.Record{Type: wal.Put, TxnID: 100, Key: 1, Value: "committed-from-wal"}); err != nil {
		t.Fatal(err)
	}
	if err := log.Append(wal.Record{Type: wal.Commit, TxnID: 100, CommitTS: 1}); err != nil {
		t.Fatal(err)
	}
	if err := log.Append(wal.Record{Type: wal.Begin, TxnID: 101}); err != nil {
		t.Fatal(err)
	}
	if err := log.Append(wal.Record{Type: wal.Put, TxnID: 101, Key: 2, Value: "lost-write"}); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	txn, _ := db.Begin()
	got, ok, err := db.Get(txn, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != "committed-from-wal" {
		t.Fatalf("recovered key=1 got %q ok=%v", got, ok)
	}
	if _, ok, err := db.Get(txn, 2); err != nil || ok {
		t.Fatalf("uncommitted WAL key recovered: ok=%v err=%v", ok, err)
	}
	_ = db.Rollback(txn)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	txn, _ = reopened.Begin()
	rows, err := reopened.Scan(txn, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rows, []Row{{Key: 1, Value: "committed-from-wal"}}) {
		t.Fatalf("rows after second reopen got %v", rows)
	}
}

func TestRollbackDoesNotRecoverAsCommitted(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	tx, _ := db.Begin()
	if err := db.Put(tx, 1, "rolled-back"); err != nil {
		t.Fatal(err)
	}
	if err := db.Rollback(tx); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	read, _ := reopened.Begin()
	if _, ok, err := reopened.Get(read, 1); err != nil || ok {
		t.Fatalf("rolled-back write recovered: ok=%v err=%v", ok, err)
	}
}

func TestWALRecoveryUsesLastWriteForSameKey(t *testing.T) {
	dir := t.TempDir()
	log, err := wal.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	_ = log.Append(wal.Record{Type: wal.Begin, TxnID: 200})
	_ = log.Append(wal.Record{Type: wal.Put, TxnID: 200, Key: 1, Value: "first"})
	_ = log.Append(wal.Record{Type: wal.Put, TxnID: 200, Key: 1, Value: "second"})
	_ = log.Append(wal.Record{Type: wal.Commit, TxnID: 200, CommitTS: 1})
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, _ := db.Begin()
	got, ok, err := db.Get(tx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != "second" {
		t.Fatalf("recovered duplicate write got %q ok=%v", got, ok)
	}
}
