package btree

import (
	"reflect"
	"testing"
)

func TestInsertGetAndRangeScan(t *testing.T) {
	tree := New(4)
	keys := []int{10, 1, 7, 3, 8, 2, 9, 4, 5, 6}
	for _, key := range keys {
		tree.Insert(key, int64(key*100))
	}

	for i := 1; i <= 10; i++ {
		got, ok := tree.Get(i)
		if !ok {
			t.Fatalf("missing key %d", i)
		}
		if got != int64(i*100) {
			t.Fatalf("key %d got value %d", i, got)
		}
	}

	entries := tree.RangeScan(3, 7)
	var got []int
	for _, ent := range entries {
		got = append(got, ent.Key)
	}
	want := []int{3, 4, 5, 6, 7}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("range keys got %v want %v", got, want)
	}
}

func TestPersistAndReload(t *testing.T) {
	dir := t.TempDir()
	tree := New(4)
	for i := 20; i >= 1; i-- {
		tree.Insert(i, int64(i))
	}
	if err := tree.Save(dir); err != nil {
		t.Fatal(err)
	}

	reloaded, err := Load(dir, 4)
	if err != nil {
		t.Fatal(err)
	}
	entries := reloaded.RangeScan(18, 20)
	got := []int{entries[0].Key, entries[1].Key, entries[2].Key}
	want := []int{18, 19, 20}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("after reload got %v want %v", got, want)
	}
}
