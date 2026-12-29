// Package store keeps keys and values in memory. It is safe to use from many goroutines at once.
package store

import "sync"

type Store struct {
	mu   sync.RWMutex // protects data
	data map[string]string
}

func New() *Store {
	return &Store{data: make(map[string]string)}
}

// Get returns the value of key. The second result is false if the key does not exist.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, ok := s.data[key]
	return value, ok
}

// Put stores value under key and replaces any old value.
func (s *Store) Put(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
}

// Delete removes key. It returns false if the key did not exist.
func (s *Store) Delete(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.data[key]
	delete(s.data, key)
	return ok
}

// Len returns the number of keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}
