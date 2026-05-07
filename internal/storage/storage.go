package storage

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const RecordsFile = "records.jsonl"

type Record struct {
	Key        int    `json:"key"`
	Value      string `json:"value"`
	TxnID      uint64 `json:"txn_id"`
	CommitTS   uint64 `json:"commit_ts"`
	Offset     int64  `json:"-"`
	ByteLength int    `json:"-"`
}

type Store struct {
	mu   sync.Mutex
	file *os.File
	path string
}

func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, RecordsFile)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &Store{file: file, path: path}, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

func (s *Store) Append(r Record) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return 0, errors.New("storage closed")
	}
	offset, err := s.file.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, err
	}
	data, err := json.Marshal(r)
	if err != nil {
		return 0, err
	}
	data = append(data, '\n')
	if _, err := s.file.Write(data); err != nil {
		return 0, err
	}
	if err := s.file.Sync(); err != nil {
		return 0, err
	}
	return offset, nil
}

func Load(dir string) ([]Record, error) {
	path := filepath.Join(dir, RecordsFile)
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var records []Record
	var offset int64
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1024), 1024*1024)
	for scanner.Scan() {
		line := append([]byte(nil), scanner.Bytes()...)
		if len(line) == 0 {
			offset++
			continue
		}
		var r Record
		if err := json.Unmarshal(line, &r); err != nil {
			return nil, err
		}
		r.Offset = offset
		r.ByteLength = len(line) + 1
		records = append(records, r)
		offset += int64(r.ByteLength)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return records, nil
}
