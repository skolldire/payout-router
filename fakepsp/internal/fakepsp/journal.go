package fakepsp

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/skolldire/payout-router/fakepsp/internal/protocol"
)

// Open restores a simulator's durable order history. A journal belongs to one
// simulated provider process and must be retained with the demo database.
func Open(provider string, visibility time.Duration, path string) (*Server, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	// An independent in-memory index over the same journal could accept the
	// same key twice. The OS releases this lock even if the simulator dies.
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, err
	}
	parent, err := os.Open(filepath.Dir(path))
	if err == nil {
		err = errors.Join(parent.Sync(), parent.Close())
	}
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	s := New(provider, visibility)
	s.journal = file
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var item record
		if err := json.Unmarshal(scanner.Bytes(), &item); err != nil || item.Key == "" || (item.Tenant == "" && item.Outcome != protocol.Absent) || item.Fingerprint == "" {
			_ = file.Close()
			return nil, errors.New("invalid provider journal record")
		}
		s.remember(item)
	}
	if err := scanner.Err(); err != nil {
		_ = file.Close()
		return nil, err
	}
	return s, nil
}

func (s *Server) Close() error {
	if s.journal == nil {
		return nil
	}
	return s.journal.Close()
}

func (s *Server) save(item record) bool {
	if s.journal != nil {
		if err := json.NewEncoder(s.journal).Encode(item); err != nil {
			s.failed = true
			return false
		}
		if err := s.journal.Sync(); err != nil {
			s.failed = true
			return false
		}
	}
	s.remember(item)
	return true
}

func (s *Server) remember(item record) {
	if item.Outcome == protocol.Succeeded && s.records[item.Key].Outcome != protocol.Succeeded {
		s.executions = append(s.executions, item.Execution)
	}
	s.records[item.Key] = item
}
