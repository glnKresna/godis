package store

import (
	"context"
	"slices"
	"time"
)

type blpopResult struct {
	key string
	val string
}

type waiter struct {
	ch      chan blpopResult
	claimed bool
}

func (s *Store) RPush(key string, elements ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	item, ok := s.lookup(key)
	if ok && item.typ != ValList {
		return 0, ErrWrongType
	}

	handedOff, remaining := s.handoffToWaiters(key, elements)
	if len(remaining) > 0 {
		if !ok {
			item = &entry{typ: ValList}
			s.data[key] = item
		}
		item.list = append(item.list, remaining...)
	}
	if handedOff > 0 || len(remaining) > 0 {
		s.touch(key)
	}

	currentLen := 0
	if item != nil {
		currentLen = len(item.list)
	}
	return currentLen + handedOff, nil
}

func (s *Store) LPush(key string, elements ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	item, ok := s.lookup(key)
	if ok && item.typ != ValList {
		return 0, ErrWrongType
	}

	handedOff, remaining := s.handoffToWaiters(key, elements)
	if len(remaining) > 0 {
		slices.Reverse(remaining)
		if !ok {
			item = &entry{typ: ValList}
			s.data[key] = item
		}
		item.list = append(remaining, item.list...)
	}
	if handedOff > 0 || len(remaining) > 0 {
		s.touch(key)
	}

	currentLen := 0
	if item != nil {
		currentLen = len(item.list)
	}
	return currentLen + handedOff, nil
}

// handoffToWaiters delivers incoming elements to FIFO blocked clients.
// Caller must hold s.mu.Lock().
func (s *Store) handoffToWaiters(key string, elements []string) (int, []string) {
	handedOff := 0
	var remaining []string

	for _, elm := range elements {
		delivered := false
		for len(s.waiters[key]) > 0 {
			w := s.waiters[key][0]
			s.waiters[key][0] = nil
			s.waiters[key] = s.waiters[key][1:]

			if len(s.waiters[key]) == 0 {
				delete(s.waiters, key)
			}

			if w.claimed {
				continue
			}

			w.claimed = true
			w.ch <- blpopResult{key: key, val: elm}
			handedOff++
			delivered = true
			break
		}

		if !delivered {
			remaining = append(remaining, elm)
		}
	}
	return handedOff, remaining
}

// removeWaiter removes target from the waiter queues of all given keys.
// Caller must hold s.mu.Lock().
func (s *Store) removeWaiter(keys []string, target *waiter) {
	for _, key := range keys {
		list := s.waiters[key]
		for i, w := range list {
			if w == target {
				copy(list[i:], list[i+1:])
				list[len(list)-1] = nil
				s.waiters[key] = list[:len(list)-1]

				if len(s.waiters[key]) == 0 {
					delete(s.waiters, key)
				}
				break
			}
		}
	}
}

func (s *Store) LRange(key string, start, stop int) ([]string, error) {
	var res []string
	var err error
	s.withReadLock(key, func(item *entry, ok bool) {
		if !ok {
			return
		}
		if item.typ != ValList {
			err = ErrWrongType
			return
		}

		list := item.list
		if len(list) == 0 {
			return
		}

		if start < 0 {
			start = len(list) + start
			if start < 0 {
				start = 0
			}
		}
		if stop < 0 {
			stop = len(list) + stop
		}
		if stop >= len(list) {
			stop = len(list) - 1
		}
		if start >= len(list) || start > stop {
			return
		}

		res = slices.Clone(list[start : stop+1])
	})
	return res, err
}

func (s *Store) LLen(key string) (int, error) {
	var n int
	var err error
	s.withReadLock(key, func(item *entry, ok bool) {
		if !ok {
			return
		}
		if item.typ != ValList {
			err = ErrWrongType
			return
		}
		n = len(item.list)
	})
	return n, err
}

func (s *Store) LPopOne(key string) (string, bool, error) {
	items, ok, err := s.LPopMany(key, 1)
	if err != nil || !ok || len(items) == 0 {
		return "", false, err
	}
	return items[0], true, nil
}

func (s *Store) RPopOne(key string) (string, bool, error) {
	items, ok, err := s.RPopMany(key, 1)
	if err != nil || !ok || len(items) == 0 {
		return "", false, err
	}
	return items[0], true, nil
}

func (s *Store) LPopMany(key string, count int) ([]string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	item, ok := s.lookup(key)
	if !ok {
		return nil, false, nil
	}
	if item.typ != ValList {
		return nil, false, ErrWrongType
	}
	if len(item.list) == 0 {
		return nil, false, nil
	}

	if count > len(item.list) {
		count = len(item.list)
	}

	popped := slices.Clone(item.list[:count])
	item.list = item.list[count:]
	if len(item.list) == 0 {
		delete(s.data, key)
	}
	if count > 0 {
		s.touch(key)
	}
	return popped, true, nil
}

func (s *Store) RPopMany(key string, count int) ([]string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	item, ok := s.lookup(key)
	if !ok {
		return nil, false, nil
	}
	if item.typ != ValList {
		return nil, false, ErrWrongType
	}
	if len(item.list) == 0 {
		return nil, false, nil
	}
	if count > len(item.list) {
		count = len(item.list)
	}

	n := len(item.list)
	popped := make([]string, count)
	for i := 0; i < count; i++ {
		popped[i] = item.list[n-1-i]
	}

	item.list = item.list[:n-count]
	if len(item.list) == 0 {
		delete(s.data, key)
	}
	if count > 0 {
		s.touch(key)
	}
	return popped, true, nil
}

func (s *Store) BLPop(ctx context.Context, keys []string, timeout time.Duration, blockForever bool) (string, string, bool, error) {
	return s.bpop(ctx, keys, timeout, blockForever, false)
}

func (s *Store) BRPop(ctx context.Context, keys []string, timeout time.Duration, blockForever bool) (string, string, bool, error) {
	return s.bpop(ctx, keys, timeout, blockForever, true)
}

func (s *Store) bpop(ctx context.Context, keys []string, timeout time.Duration, blockForever bool, fromTail bool) (string, string, bool, error) {
	s.mu.Lock()

	// 1. Validate all key types first
	for _, key := range keys {
		if item, ok := s.lookup(key); ok && item.typ != ValList {
			s.mu.Unlock()
			return "", "", false, ErrWrongType
		}
	}

	// 2. Immediate pop from the first non-empty list in left-to-right order
	for _, key := range keys {
		if item, ok := s.lookup(key); ok && len(item.list) > 0 {
			var popped string
			if fromTail {
				lastIdx := len(item.list) - 1
				popped = item.list[lastIdx]
				item.list = item.list[:lastIdx]
			} else {
				popped = item.list[0]
				item.list = item.list[1:]
			}
			if len(item.list) == 0 {
				delete(s.data, key)
			}
			s.touch(key)
			s.mu.Unlock()
			return key, popped, true, nil
		}
	}

	// 3. Deduplicate keys and register a single waiter across all of them
	uniqueKeys := make([]string, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if _, exists := seen[key]; !exists {
			seen[key] = struct{}{}
			uniqueKeys = append(uniqueKeys, key)
		}
	}

	w := &waiter{ch: make(chan blpopResult, 1)}
	for _, key := range uniqueKeys {
		s.waiters[key] = append(s.waiters[key], w)
	}
	s.mu.Unlock()

	var timeoutCh <-chan time.Time
	if !blockForever {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		timeoutCh = timer.C
	}

	select {
	case res := <-w.ch:
		s.mu.Lock()
		s.removeWaiter(uniqueKeys, w)
		s.mu.Unlock()
		return res.key, res.val, true, nil

	case <-timeoutCh:
		s.mu.Lock()
		s.removeWaiter(uniqueKeys, w)
		if w.claimed {
			s.mu.Unlock()
			res := <-w.ch
			return res.key, res.val, true, nil
		}
		w.claimed = true
		s.mu.Unlock()
		return "", "", false, nil

	case <-ctx.Done():
		s.mu.Lock()
		s.removeWaiter(uniqueKeys, w)
		if w.claimed {
			res := <-w.ch
			item, ok := s.lookup(res.key)
			if !ok {
				item = &entry{typ: ValList}
				s.data[res.key] = item
			}
			item.list = append([]string{res.val}, item.list...)
			if len(s.waiters[res.key]) > 0 {
				popped := item.list[0]
				item.list = item.list[1:]
				if len(item.list) == 0 {
					delete(s.data, res.key)
				}
				s.handoffToWaiters(res.key, []string{popped})
			}
		} else {
			w.claimed = true
		}
		s.mu.Unlock()
		return "", "", false, ctx.Err()
	}
}
