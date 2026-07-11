package engine

import "sync"

// store is a concurrent map of id -> *T. Entries are created once and never
// replaced, so lookups of a known id never take the write lock.
type store[T any] struct {
	mu      sync.RWMutex
	entries map[string]*T
}

func newStore[T any]() *store[T] {
	return &store[T]{entries: make(map[string]*T)}
}

func (s *store[T]) get(id string) (*T, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, ok := s.entries[id]

	return entry, ok
}

// getOrCreate returns the entry for id, adding a zero-valued one if absent.
func (s *store[T]) getOrCreate(id string) *T {
	if entry, ok := s.get(id); ok {
		return entry
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Another writer may have created it between the two locks.
	if entry, ok := s.entries[id]; ok {
		return entry
	}

	entry := new(T)
	s.entries[id] = entry

	return entry
}
