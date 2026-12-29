package store

import (
	"errors"
	"math"
	"path"
	"strconv"
	"sync"
	"time"
)

var (
	ErrWrongType  = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	ErrNotInteger = errors.New("ERR value is not an integer or out of range")
)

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
	mu       sync.RWMutex
	data     map[string]*entry
	waiters  map[string][]*waiter
	versions map[string]uint64
}

func NewStore() *Store {
	return &Store{
		data:     make(map[string]*entry),
		waiters:  make(map[string][]*waiter),
		versions: make(map[string]uint64),
	}
}

// touch advances a key's monotonic mutation version so WATCH checks catch
// every write, including ABA updates (A -> B -> A) and deletes.
// Caller must hold s.mu.Lock().
func (s *Store) touch(key string) {
	s.versions[key]++
}

// KeyVersion returns the current mutation version for key.
func (s *Store) KeyVersion(key string) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.versions[key]
}

// AnyModified reports whether any key in watched has been touched since its
// recorded version.
func (s *Store) AnyModified(watched map[string]uint64) bool {
	if len(watched) == 0 {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for key, ver := range watched {
		if s.versions[key] != ver {
			return true
		}
	}
	return false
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
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = time.Now().Add(ttl)
	}
	s.SetWithExpiry(key, val, expiresAt)
}

func (s *Store) SetWithExpiry(key, val string, expiresAt time.Time) {
	item := &entry{
		typ:       ValString,
		str:       val,
		expiresAt: expiresAt,
	}

	s.mu.Lock()
	s.data[key] = item
	s.touch(key)
	s.mu.Unlock()
}

func (s *Store) Keys(pattern string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	var keys []string
	for k := range s.data {
		if _, ok := s.lookup(k); !ok {
			continue
		}
		if pattern == "*" {
			keys = append(keys, k)
			continue
		}
		if matched, err := path.Match(pattern, k); err == nil && matched {
			keys = append(keys, k)
		}
	}
	return keys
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
			s.touch(key)
			deleted++
		}
	}
	return deleted
}

func (s *Store) Incr(key string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	item, ok := s.lookup(key)
	if ok && item.typ != ValString {
		return 0, ErrWrongType
	}

	// Key doesn't exist yet -> create a new &entry
	if !ok {
		s.data[key] = &entry{
			typ: ValString,
			str: "1",
		}
		s.touch(key)
		return 1, nil
	}

	// Key already exists -> parse, validate, and mutate
	val, err := strconv.ParseInt(item.str, 10, 64)
	if err != nil {
		return 0, ErrNotInteger
	}
	if val == math.MaxInt64 {
		return 0, ErrNotInteger
	}

	val++
	item.str = strconv.FormatInt(val, 10)
	s.touch(key)
	return val, nil
}
