package txn

import "sync"

type Write struct {
	Key   int
	Value string
}

type Txn struct {
	ID       uint64
	Snapshot uint64
	Writes   map[int]string
	Closed   bool
}

type Manager struct {
	mu       sync.Mutex
	nextID   uint64
	commitTS uint64
}

func NewManager(maxCommitTS uint64) *Manager {
	return &Manager{nextID: maxCommitTS + 1, commitTS: maxCommitTS}
}

func (m *Manager) Begin() *Txn {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.nextID
	m.nextID++
	return &Txn{ID: id, Snapshot: m.commitTS, Writes: make(map[int]string)}
}

func (m *Manager) NextCommitTS() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commitTS++
	return m.commitTS
}

func (m *Manager) CurrentCommitTS() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.commitTS
}

func (m *Manager) Observe(txnID, commitTS uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if txnID >= m.nextID {
		m.nextID = txnID + 1
	}
	if commitTS > m.commitTS {
		m.commitTS = commitTS
	}
}
