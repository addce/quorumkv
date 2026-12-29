// Package store is a key-value store that survives a crash.
//
// The data lives in a map, so reads are fast. Every change goes to a log file on disk first.
// After a restart, Open reads the last snapshot, runs the log again, and has the same data back.
package store

import (
	"errors"
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/addce/quorumkv/internal/wal"
)

var ErrClosed = errors.New("store: closed")

// maxBatch is the largest number of changes that share one disk flush.
const maxBatch = 1024

type Options struct {
	// NoFsync is faster, but a power failure can lose the latest changes.
	NoFsync bool
	// SnapshotBytes is the log size that triggers a snapshot. 0 means 64 MB.
	SnapshotBytes int64
}

type Store struct {
	mu   sync.RWMutex // protects data
	data map[string]string

	// Only the run goroutine uses these after Open, so they need no lock.
	dir     string
	options Options
	log     *wal.Log
	seq     uint64 // number of the last command in the log

	closing sync.RWMutex // protects closed, and keeps Close from closing a channel in use
	closed  bool
	writes  chan write
	done    chan struct{}
}

// write is one waiting caller of Put or Delete.
type write struct {
	command Command
	result  chan result
}

type result struct {
	existed bool
	err     error
}

// Open loads the data in dir, or starts empty if there is none.
func Open(dir string, options Options) (*Store, error) {
	if options.SnapshotBytes == 0 {
		options.SnapshotBytes = 64 << 20
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{
		data:    make(map[string]string),
		dir:     dir,
		options: options,
		writes:  make(chan write, maxBatch),
		done:    make(chan struct{}),
	}
	if err := s.loadSnapshot(); err != nil {
		return nil, err
	}
	fromSnapshot, replayed := s.seq, 0
	l, dropped, err := wal.Open(filepath.Join(dir, "log"), !options.NoFsync, func(payload []byte) error {
		c, err := decode(payload)
		if err != nil {
			return err
		}
		// After a crash between a snapshot and emptying the log, the log still has old commands.
		if c.Seq <= fromSnapshot {
			return nil
		}
		s.apply(c)
		s.seq = c.Seq
		replayed++
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.log = l
	log.Printf("loaded %d keys: snapshot up to change %d, then %d changes from the log", len(s.data), fromSnapshot, replayed)
	if dropped > 0 {
		log.Printf("removed %d bytes of an unfinished write from the end of the log", dropped)
	}
	go s.run()
	return s, nil
}

// Get returns the value of key. The second result is false if the key does not exist.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, ok := s.data[key]
	return value, ok
}

// Put stores value under key. When it returns nil, the change survives a crash.
func (s *Store) Put(key, value string) error {
	_, err := s.submit(Command{Op: OpPut, Key: key, Value: value})
	return err
}

// Delete removes key. It returns false if the key did not exist.
func (s *Store) Delete(key string) (bool, error) {
	return s.submit(Command{Op: OpDelete, Key: key})
}

// submit hands a command to the run goroutine and waits for the result.
func (s *Store) submit(c Command) (bool, error) {
	s.closing.RLock()
	if s.closed {
		s.closing.RUnlock()
		return false, ErrClosed
	}
	w := write{command: c, result: make(chan result, 1)}
	s.writes <- w
	s.closing.RUnlock()
	r := <-w.result
	return r.existed, r.err
}

// run is the only goroutine that changes the store, so all changes have one clear order.
//
// While it waits for the disk, new writes queue up. It takes all of them in the next round and
// flushes them together ("group commit"): 50 waiting clients cost one disk flush, not 50.
func (s *Store) run() {
	defer close(s.done)
	for first := range s.writes {
		waiting := []write{first}
		for len(waiting) < maxBatch && len(s.writes) > 0 {
			waiting = append(waiting, <-s.writes)
		}
		batch := make([]Command, len(waiting))
		for i, w := range waiting {
			s.seq++
			w.command.Seq = s.seq
			batch[i] = w.command
		}

		existed, err := s.commit(batch)
		for i, w := range waiting {
			if err != nil {
				w.result <- result{err: err}
			} else {
				w.result <- result{existed: existed[i]}
			}
		}

		if err == nil && s.log.Size() >= s.options.SnapshotBytes {
			if err := s.saveSnapshot(); err != nil {
				log.Printf("snapshot failed, the log keeps growing: %v", err)
			}
		}
	}
}

// commit makes a batch of changes permanent, then visible to readers.
// For each command it returns whether the key existed before.
func (s *Store) commit(batch []Command) ([]bool, error) {
	if err := s.writeLog(batch); err != nil {
		return nil, err
	}
	return s.applyAll(batch), nil
}

// writeLog puts the batch in the log file and waits until it is on the disk.
func (s *Store) writeLog(batch []Command) error {
	payloads := make([][]byte, len(batch))
	for i, c := range batch {
		payloads[i] = c.encode()
	}
	return s.log.Append(payloads...)
}

// applyAll changes the data in memory. From then on, readers see the batch.
func (s *Store) applyAll(batch []Command) []bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	existed := make([]bool, len(batch))
	for i, c := range batch {
		existed[i] = s.apply(c)
	}
	return existed
}

// apply runs one command on the data and returns whether the key existed before.
// The caller holds the lock.
func (s *Store) apply(c Command) bool {
	_, existed := s.data[c.Key]
	switch c.Op {
	case OpPut:
		// TODO 1a: store c.Value under c.Key.
			s.data[c.Key] = c.Value
	case OpDelete:
		// TODO 1b: delete c.Key.
		delete(s.data, c.Key)
	}
	return existed
}

// Len returns the number of keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Close finishes the waiting writes and closes the log.
func (s *Store) Close() error {
	s.closing.Lock()
	if s.closed {
		s.closing.Unlock()
		return nil
	}
	s.closed = true
	close(s.writes)
	s.closing.Unlock()
	<-s.done
	return s.log.Close()
}
