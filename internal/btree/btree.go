package btree

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
)

const FileName = "index.json"

type Entry struct {
	Key   int
	Value int64
}

type node struct {
	Leaf     bool    `json:"leaf"`
	Keys     []int   `json:"keys"`
	Values   []int64 `json:"values,omitempty"`
	Children []*node `json:"children,omitempty"`
	Next     *node   `json:"-"`
}

type Tree struct {
	Order int   `json:"order"`
	Root  *node `json:"root"`
}

func New(order int) *Tree {
	if order < 3 {
		order = 3
	}
	return &Tree{Order: order, Root: &node{Leaf: true}}
}

func Load(dir string, order int) (*Tree, error) {
	path := filepath.Join(dir, FileName)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return New(order), nil
	}
	if err != nil {
		return nil, err
	}
	var t Tree
	if err := json.Unmarshal(data, &t); err != nil {
		return nil, err
	}
	if t.Order == 0 {
		t.Order = order
	}
	if t.Root == nil {
		t.Root = &node{Leaf: true}
	}
	t.rebuildLeafLinks()
	return &t, nil
}

func (t *Tree) Save(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(t, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, FileName), data, 0o644)
}

func (t *Tree) Get(key int) (int64, bool) {
	leaf := t.findLeaf(key)
	i := sort.SearchInts(leaf.Keys, key)
	if i < len(leaf.Keys) && leaf.Keys[i] == key {
		return leaf.Values[i], true
	}
	return 0, false
}

func (t *Tree) Insert(key int, value int64) {
	promotedKey, right, split := t.insert(t.Root, key, value)
	if !split {
		return
	}
	t.Root = &node{
		Leaf:     false,
		Keys:     []int{promotedKey},
		Children: []*node{t.Root, right},
	}
}

func (t *Tree) RangeScan(start, end int) []Entry {
	if start > end {
		return nil
	}
	leaf := t.findLeaf(start)
	var out []Entry
	for leaf != nil {
		for i, key := range leaf.Keys {
			if key < start {
				continue
			}
			if key > end {
				return out
			}
			out = append(out, Entry{Key: key, Value: leaf.Values[i]})
		}
		leaf = leaf.Next
	}
	return out
}

func (t *Tree) insert(n *node, key int, value int64) (int, *node, bool) {
	if n.Leaf {
		i := sort.SearchInts(n.Keys, key)
		if i < len(n.Keys) && n.Keys[i] == key {
			n.Values[i] = value
			return 0, nil, false
		}
		n.Keys = insertInt(n.Keys, i, key)
		n.Values = insertInt64(n.Values, i, value)
		if len(n.Keys) < t.Order {
			return 0, nil, false
		}
		return t.splitLeaf(n)
	}

	childIdx := sort.Search(len(n.Keys), func(i int) bool { return key < n.Keys[i] })
	promotedKey, right, split := t.insert(n.Children[childIdx], key, value)
	if !split {
		return 0, nil, false
	}
	n.Keys = insertInt(n.Keys, childIdx, promotedKey)
	n.Children = insertNode(n.Children, childIdx+1, right)
	if len(n.Keys) < t.Order {
		return 0, nil, false
	}
	return t.splitInternal(n)
}

func (t *Tree) splitLeaf(left *node) (int, *node, bool) {
	mid := len(left.Keys) / 2
	right := &node{
		Leaf:   true,
		Keys:   append([]int(nil), left.Keys[mid:]...),
		Values: append([]int64(nil), left.Values[mid:]...),
		Next:   left.Next,
	}
	left.Keys = append([]int(nil), left.Keys[:mid]...)
	left.Values = append([]int64(nil), left.Values[:mid]...)
	left.Next = right
	// In a B+ tree, internal separator keys copy the first key in the new
	// right leaf. The row value stays only in leaves, keeping scans simple.
	return right.Keys[0], right, true
}

func (t *Tree) splitInternal(left *node) (int, *node, bool) {
	mid := len(left.Keys) / 2
	promoted := left.Keys[mid]
	right := &node{
		Leaf:     false,
		Keys:     append([]int(nil), left.Keys[mid+1:]...),
		Children: append([]*node(nil), left.Children[mid+1:]...),
	}
	left.Keys = append([]int(nil), left.Keys[:mid]...)
	left.Children = append([]*node(nil), left.Children[:mid+1]...)
	return promoted, right, true
}

func (t *Tree) findLeaf(key int) *node {
	n := t.Root
	for !n.Leaf {
		i := sort.Search(len(n.Keys), func(i int) bool { return key < n.Keys[i] })
		n = n.Children[i]
	}
	return n
}

func (t *Tree) rebuildLeafLinks() {
	var leaves []*node
	var walk func(*node)
	walk = func(n *node) {
		if n == nil {
			return
		}
		if n.Leaf {
			leaves = append(leaves, n)
			return
		}
		for _, child := range n.Children {
			walk(child)
		}
	}
	walk(t.Root)
	for i := 0; i+1 < len(leaves); i++ {
		leaves[i].Next = leaves[i+1]
	}
}

func insertInt(xs []int, i, v int) []int {
	xs = append(xs, 0)
	copy(xs[i+1:], xs[i:])
	xs[i] = v
	return xs
}

func insertInt64(xs []int64, i int, v int64) []int64 {
	xs = append(xs, 0)
	copy(xs[i+1:], xs[i:])
	xs[i] = v
	return xs
}

func insertNode(xs []*node, i int, v *node) []*node {
	xs = append(xs, nil)
	copy(xs[i+1:], xs[i:])
	xs[i] = v
	return xs
}
