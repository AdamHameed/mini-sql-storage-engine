package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"

	"mini-sql-storage-engine/internal/engine"
)

func main() {
	dir := filepath.Join(".", "data")
	_ = os.RemoveAll(dir)

	db, err := engine.Open(dir)
	if err != nil {
		log.Fatal(err)
	}

	tx, _ := db.Begin()
	for i := 1; i <= 8; i++ {
		if err := db.Put(tx, i, fmt.Sprintf("user-%02d", i)); err != nil {
			log.Fatal(err)
		}
	}
	if err := db.Commit(tx); err != nil {
		log.Fatal(err)
	}

	readTx, _ := db.Begin()
	value, ok, _ := db.Get(readTx, 3)
	fmt.Printf("point lookup key=3 ok=%v value=%q\n", ok, value)
	rows, _ := db.Scan(readTx, 2, 5)
	fmt.Printf("range scan 2..5: %v\n", rows)
	_ = db.Rollback(readTx)

	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			t, _ := db.Begin()
			rows, _ := db.Scan(t, 1, 10)
			fmt.Printf("reader %d saw %d rows\n", id, len(rows))
			_ = db.Rollback(t)
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		t, _ := db.Begin()
		_ = db.Put(t, 9, "user-09")
		_ = db.Commit(t)
		fmt.Println("writer committed key=9")
	}()
	wg.Wait()

	if err := db.Close(); err != nil {
		log.Fatal(err)
	}

	reopened, err := engine.Open(dir)
	if err != nil {
		log.Fatal(err)
	}
	defer reopened.Close()
	t, _ := reopened.Begin()
	rows, _ = reopened.Scan(t, 1, 10)
	fmt.Printf("after reopen: %v\n", rows)
	_ = reopened.Rollback(t)
}
