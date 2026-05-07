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

func TestMissingKeysAndRangeBoundaries(t *testing.T) {
	tree := New(4)
	for _, key := range []int{2, 4, 6, 8} {
		tree.Insert(key, int64(key))
	}

	if _, ok := tree.Get(5); ok {
		t.Fatal("missing key 5 was found")
	}
	if got := tree.RangeScan(9, 1); len(got) != 0 {
		t.Fatalf("reverse range got %v want empty", got)
	}

	entries := tree.RangeScan(3, 7)
	var got []int
	for _, ent := range entries {
		got = append(got, ent.Key)
	}
	want := []int{4, 6}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("exclusive boundary gaps got %v want %v", got, want)
	}

	entries = tree.RangeScan(4, 4)
	if len(entries) != 1 || entries[0].Key != 4 {
		t.Fatalf("single-key boundary got %v", entries)
	}
}

func TestNodeSplittingAndSortedLargeRange(t *testing.T) {
	tree := New(3)
	for i := 50; i >= 1; i-- {
		tree.Insert(i, int64(i*10))
	}
	if tree.Root.Leaf {
		t.Fatal("expected root to split into an internal node")
	}

	entries := tree.RangeScan(1, 50)
	if len(entries) != 50 {
		t.Fatalf("got %d entries want 50", len(entries))
	}
	for i, ent := range entries {
		wantKey := i + 1
		if ent.Key != wantKey || ent.Value != int64(wantKey*10) {
			t.Fatalf("entry %d got %+v want key=%d value=%d", i, ent, wantKey, wantKey*10)
		}
	}
}

func TestUpdateExistingKey(t *testing.T) {
	tree := New(4)
	tree.Insert(10, 100)
	tree.Insert(10, 200)

	got, ok := tree.Get(10)
	if !ok || got != 200 {
		t.Fatalf("updated key got %d ok=%v", got, ok)
	}
	entries := tree.RangeScan(1, 20)
	if len(entries) != 1 || entries[0].Value != 200 {
		t.Fatalf("duplicate key appeared in scan: %v", entries)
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
