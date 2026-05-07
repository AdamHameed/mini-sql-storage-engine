package wal

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

const FileName = "wal.jsonl"

type RecordType string

const (
	Begin    RecordType = "BEGIN"
	Put      RecordType = "PUT"
	Commit   RecordType = "COMMIT"
	Rollback RecordType = "ROLLBACK"
)

type Record struct {
	Type     RecordType `json:"type"`
	TxnID    uint64     `json:"txn_id"`
	Key      int        `json:"key,omitempty"`
	Value    string     `json:"value,omitempty"`
	CommitTS uint64     `json:"commit_ts,omitempty"`
}

type Log struct {
	mu   sync.Mutex
	file *os.File
	path string
}

func Open(dir string) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, FileName)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &Log{file: file, path: path}, nil
}

func (l *Log) Append(r Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return errors.New("wal closed")
	}
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if _, err := l.file.Write(data); err != nil {
		return err
	}
	return l.file.Sync()
}

func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}

type TxnReplay struct {
	TxnID    uint64
	CommitTS uint64
	Writes   []Record
}

func Recover(dir string) ([]TxnReplay, uint64, error) {
	path := filepath.Join(dir, FileName)
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	defer file.Close()

	writes := map[uint64][]Record{}
	commits := map[uint64]uint64{}
	rolledBack := map[uint64]bool{}
	var maxCommitTS uint64
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1024), 1024*1024)
	for scanner.Scan() {
		var r Record
		if err := json.Unmarshal(scanner.Bytes(), &r); err != nil {
			return nil, 0, err
		}
		switch r.Type {
		case Put:
			writes[r.TxnID] = append(writes[r.TxnID], r)
		case Commit:
			commits[r.TxnID] = r.CommitTS
			if r.CommitTS > maxCommitTS {
				maxCommitTS = r.CommitTS
			}
		case Rollback:
			rolledBack[r.TxnID] = true
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, 0, err
	}

	var replay []TxnReplay
	for txnID, commitTS := range commits {
		if rolledBack[txnID] {
			continue
		}
		replay = append(replay, TxnReplay{TxnID: txnID, CommitTS: commitTS, Writes: writes[txnID]})
	}
	return replay, maxCommitTS, nil
}
