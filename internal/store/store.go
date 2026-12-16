package store

import (
	"errors"
	"sync"
	"time"
)

var ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

type valueType uint8

const (
	ValString valueType = iota + 1
	ValList
)

type entry struct {
	typ       valueType
	str       string
	list      []string
	expiresAt time.Time
}

type Store struct {
	mu      sync.RWMutex
	data    map[string]*entry
	waiters map[string][]*waiter
}

func NewStore() *Store {
	return &Store{
		data:    make(map[string]*entry),
		waiters: make(map[string][]*waiter),
	}
}

// withReadLock runs fn under RLock for live/missing keys, upgrading to Lock
// via lookup only if the key is expired and needs passive deletion.
func (s *Store) withReadLock(key string, fn func(item *entry, ok bool)) {
	s.mu.RLock()
	item, ok := s.data[key]
	if ok && !item.expiresAt.IsZero() && time.Now().After(item.expiresAt) {
		s.mu.RUnlock()
		s.mu.Lock()
		defer s.mu.Unlock()
		item, ok = s.lookup(key)
		fn(item, ok)
		return
	}
	defer s.mu.RUnlock()
	fn(item, ok)
}

// lookup retrieves a live entry, passively deleting it if expired.
// Caller must hold s.mu.Lock().
func (s *Store) lookup(key string) (*entry, bool) {
	item, ok := s.data[key]
	if !ok {
		return nil, false
	}
	if !item.expiresAt.IsZero() && time.Now().After(item.expiresAt) {
		delete(s.data, key)
		return nil, false
	}
	return item, true
}

func (s *Store) Set(key, val string, ttl time.Duration) {
	item := &entry{
		typ: ValString,
		str: val,
	}
	if ttl > 0 {
		item.expiresAt = time.Now().Add(ttl)
	}

	s.mu.Lock()
	s.data[key] = item
	s.mu.Unlock()
}

func (s *Store) Get(key string) (string, bool, error) {
	var val string
	var found bool
	var err error
	s.withReadLock(key, func(item *entry, ok bool) {
		if !ok {
			return
		}
		if item.typ != ValString {
			err = ErrWrongType
			return
		}
		val = item.str
		found = true
	})
	return val, found, err
}

func (s *Store) Del(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	deleted := 0
	for _, key := range keys {
		if _, ok := s.lookup(key); ok {
			delete(s.data, key)
			deleted++
		}
	}
	return deleted
}