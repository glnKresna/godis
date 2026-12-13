package main

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type entry struct {
	val string
	expiresAt time.Time
}

var (
	store = make(map[string]entry)
	lists = make(map[string][]string)
	waiters = make(map[string][]chan string)
	mu sync.RWMutex
)

func main() {
	l, err := net.Listen("tcp", "0.0.0.0:6379")
	if err != nil {
		fmt.Println("Failed to bind to port 6379")
		os.Exit(1)
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error accepting connection:", err.Error())
			os.Exit(1)
		}

		go handleConnection(conn)
	}
}

func handleConnection(conn net.Conn) {
	defer conn.Close()
	buf := make([]byte, 1024)

	for {
		n, err := conn.Read(buf)
		if err != nil {
			return
		}

		args, err := parseRESP(buf[:n])
		if err != nil || len(args) == 0 {
			continue
		}

		resp := dispatchCommand(args)
		if _, err := conn.Write(resp); err != nil {
			return
		}
	}
}

func dispatchCommand(args []string) []byte {
	switch strings.ToUpper(args[0]) {
	case "PING":
		return handlePing(args)
	case "ECHO":
		return handleEcho(args)
	case "SET":
		return handleSet(args)
	case "GET":
		return handleGet(args)
	case "RPUSH":
		return handleRPush(args)
	case "LPUSH":
		return handleLPush(args)
	case "LRANGE":
		return handleLRange(args)
	case "LLEN":
		return handleLLen(args)
	case "LPOP":
		return handleLPop(args)
	case "BLPOP":
		return handleBLPop(args)
	default:
		return encodeError("unknown command")
	}
}

// --- General & String Handlers ---

func handlePing(args []string) []byte {
	if len(args) >= 2 {
		return encodeBulkString(args[1])
	}
	return encodeSimpleString("PONG")
}

func handleEcho(args []string) []byte {
	if len(args) < 2 {
		return encodeError("wrong number of arguments for 'echo' command")
	}
	return encodeBulkString(args[1])
}

func handleSet(args []string) []byte {
	if len(args) < 3 {
		return encodeError("wrong number of arguments for 'set' command")
	}

	item := entry{val: args[2]}
	if len(args) >= 5 {
		option := strings.ToUpper(args[3])
		ttl, err := strconv.Atoi(args[4])
		if err == nil {
			if option == "PX" {
				item.expiresAt = time.Now().Add(time.Duration(ttl) * time.Millisecond)
			} else if option == "EX" {
				item.expiresAt = time.Now().Add(time.Duration(ttl) * time.Second)
			}
		}
	}

	mu.Lock()
	store[args[1]] = item
	mu.Unlock()

	return encodeSimpleString("OK")
}

func handleGet(args []string) []byte {
	if len(args) < 2 {
		return encodeError("wrong number of arguments for 'get' command")
	}

	mu.Lock()
	item, ok := store[args[1]]
	if ok && !item.expiresAt.IsZero() && time.Now().After(item.expiresAt) {
		delete(store, args[1])
		ok = false
	}
	mu.Unlock()

	if !ok {
		return encodeNullBulk()
	}
	return encodeBulkString(item.val)
}

func handleRPush(args []string) []byte {
	if len(args) < 3 {
		return encodeError("wrong number of arguments for 'rpush' command")
	}

	mu.Lock()
	handedOff, remaining := handoffToWaiters(args[1], args[2:])
	if len(remaining) > 0 {
		lists[args[1]] = append(lists[args[1]], remaining...)
	}
	total := len(lists[args[1]]) + handedOff
	mu.Unlock()

	return encodeInteger(total)
}

func handleLPush(args []string) []byte {
	if len(args) < 3 {
		return encodeError("wrong number of arguments for 'lpush' command")
	}

	mu.Lock()
	handedOff, remaining := handoffToWaiters(args[1], args[2:])
	if len(remaining) > 0 {
		slices.Reverse(remaining)
		lists[args[1]] = append(remaining, lists[args[1]]...)
	}
	total := len(lists[args[1]]) + handedOff
	mu.Unlock()

	return encodeInteger(total)
}

// handoffToWaiters delivers incoming elements to FIFO blocked clients.
// Caller must hold mu.Lock().
func handoffToWaiters(key string, elements []string) (int, []string) {
	handedOff := 0
	var remaining []string

	for _, elm := range elements {
		if len(waiters[key]) > 0 {
			ch := waiters[key][0]
			waiters[key] = waiters[key][1:]
			if len(waiters[key]) == 0 {
				delete(waiters, key)
			}
			ch <- elm
			handedOff++
		} else {
			remaining = append(remaining, elm)
		}
	}

	return handedOff, remaining
}

func handleLRange(args []string) []byte {
	if len(args) < 4 {
		return encodeError("wrong number of arguments for 'lrange' command")
	}

	start, err := strconv.Atoi(args[2])
	if err != nil {
		return encodeError("value is not an integer or out of range")
	}

	stop, err := strconv.Atoi(args[3])
	if err != nil {
		return encodeError("value is not an integer or out of range")
	}

	mu.RLock()
	defer mu.RUnlock()

	s, ok := lists[args[1]]
	if !ok {
		return encodeArray(nil)
	}

	if start < 0 {
		start = len(s) + start
		if start < 0 {
			start = 0
		}
	}
	if stop < 0 {
		stop = len(s) + stop
	}
	if stop >= len(s) {
		stop = len(s) - 1
	}
	if start >= len(s) || start > stop {
		return encodeArray(nil)
	}

	return encodeArray(s[start : stop+1])
}

func handleLLen(args []string) []byte {
	if len(args) < 2 {
		return encodeError("wrong number of arguments for 'llen' command")
	}

	mu.RLock()
	llen := len(lists[args[1]])
	mu.RUnlock()

	return encodeInteger(llen)
}

func handleLPop(args []string) []byte {
	if len(args) < 2 {
		return encodeError("wrong number of arguments for 'lpop' command")
	}

	// Single-element mode: LPOP <key>
	if len(args) == 2 {
		mu.Lock()
		s, ok := lists[args[1]]
		if !ok || len(s) == 0 {
			mu.Unlock()
			return encodeNullBulk()
		}

		pop, remaining := s[0], s[1:]
		if len(remaining) == 0 {
			delete(lists, args[1])
		} else {
			lists[args[1]] = remaining
		}
		mu.Unlock()

		return encodeBulkString(pop)
	}

	// Multi-element mode: LPOP <key> <count>
	count, err := strconv.Atoi(args[2])
	if err != nil || count < 0 {
		return encodeError("value is not an integer or out of range")
	}

	mu.Lock()
	s, ok := lists[args[1]]
	if !ok || len(s) == 0 {
		mu.Unlock()
		return encodeNullArray()
	}

	if count > len(s) {
		count = len(s)
	}

	popped := slices.Clone(s[:count])
	remaining := s[count:]
	if len(remaining) == 0 {
		delete(lists, args[1])
	} else {
		lists[args[1]] = remaining
	}
	mu.Unlock()

	return encodeArray(popped)
}

func handleBLPop(args []string) []byte {
	if len(args) < 3 {
		return encodeError("wrong number of arguments for 'blpop' command")
	}

	sec, err := strconv.ParseFloat(args[2], 64)
	if err != nil || sec < 0 {
		return encodeError("invalid")
	}

	mu.Lock()
	var popped string
	s, ok := lists[args[1]]

	if ok && len(s) > 0 {
		popped, s = s[0], s[1:]
		if len(s) == 0 {
			delete(lists, args[1])
		} else {
			lists[args[1]] = s
		}
		mu.Unlock()
		return encodeArray([]string{args[1], popped})
	}

	buffer := make(chan string, 1)
	waiters[args[1]] = append(waiters[args[1]], buffer)
	mu.Unlock()

	if sec == 0 {
		popped = <-buffer
	} else {
		timeout := time.Duration(sec * float64(time.Second))
		select {
		case val := <-buffer:
			popped = val
		case <-time.After(timeout):
			mu.Lock()
			waiterList := waiters[args[1]]
			found := false
			for i, ch := range waiterList {
				if ch == buffer {
					waiters[args[1]] = append(waiterList[:i], waiterList[i+1:]...)
					if len(waiters[args[1]]) == 0 {
						delete(waiters, args[1])
					}
					found = true
					break
				}
			}
			mu.Unlock()

			if !found {
				popped = <-buffer
			} else {
				return encodeNullArray()
			}
		}
	}

	return encodeArray([]string{args[1], popped})
}

// --- RESP Parser & Encoders ---

func parseRESP(data []byte) ([]string, error) {
	if len(data) == 0 || data[0] != '*' {
		return nil, errors.New("expected array prefix")
	}

	pos := 1
	idx := bytes.Index(data[pos:], []byte("\r\n"))
	if idx == -1 {
		return nil, errors.New("missing array header CRLF")
	}

	count, err := strconv.Atoi(string(data[pos : pos+idx]))
	if err != nil || count < 0 {
		return nil, errors.New("invalid array length")
	}
	pos += idx + 2

	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		if pos >= len(data) || data[pos] != '$' {
			return nil, errors.New("expected bulk string prefix")
		}
		pos++

		idx := bytes.Index(data[pos:], []byte("\r\n"))
		if idx == -1 {
			return nil, errors.New("missing bulk length CRLF")
		}

		strLen, err := strconv.Atoi(string(data[pos : pos+idx]))
		if err != nil || strLen < 0 {
			return nil, errors.New("invalid bulk string length")
		}
		pos += idx + 2

		if pos+strLen+2 > len(data) {
			return nil, errors.New("incomplete bulk payload")
		}

		args = append(args, string(data[pos:pos+strLen]))
		pos += strLen + 2
	}

	return args, nil
}

func encodeSimpleString(s string) []byte { return []byte("+" + s + "\r\n") }
func encodeError(msg string) []byte { return []byte("-ERR " + msg + "\r\n") }
func encodeInteger(n int) []byte { return []byte(fmt.Sprintf(":%d\r\n", n)) }
func encodeBulkString(s string) []byte { return []byte(fmt.Sprintf("$%d\r\n%s\r\n", len(s), s)) }
func encodeNullBulk() []byte { return []byte("$-1\r\n") }
func encodeNullArray() []byte { return []byte("*-1\r\n") }

func encodeArray(items []string) []byte {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("*%d\r\n", len(items)))
	for _, item := range items {
		sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(item), item))
	}
	return []byte(sb.String())
}