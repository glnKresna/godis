package main

import (
	"fmt"
	"net"
	"os"
	"bytes"
	"strconv"
	"strings"
	"slices"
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

func handleConnection(conn net.Conn) {
	defer conn.Close()
	buf := make([]byte, 1024)

	for {
		n, err := conn.Read(buf)
		if err != nil {
			return
		}

		data := buf[:n]
		pos := 0
		var args []string

		if len(data) > 0 && data[pos] == '*' {
			pos++
		}

		idx := bytes.Index(data[pos:], []byte("\r\n"))
		count, err := strconv.Atoi(string(data[pos: pos+idx]))
		if err != nil {
			continue
		}

		pos += idx + 2

		for i := 0; i < count; i++ {
			if data[pos] == '$' {
				pos++
			}

			idx := bytes.Index(data[pos:], []byte("\r\n"))
			strLen, err := strconv.Atoi(string(data[pos: pos+idx]))
			if err != nil {
				return
			}

			pos += idx + 2
			args = append(args, string(data[pos: pos+strLen]))
			pos += strLen + 2
		}

		if len(args) == 0 {
			continue
		}

		switch strings.ToUpper(args[0]) {
			case "PING":
				_, err = conn.Write([]byte("+PONG\r\n"))
				if err != nil {
					return
				}

			case "ECHO":
				if len(args) >= 2 {
					resp := fmt.Sprintf("$%d\r\n%s\r\n", len(args[1]), args[1])
					_, err = conn.Write([]byte(resp))
					if err != nil {
						return
					}
				}

			case "SET":
				if len(args) >= 3 {
					item := entry{val: args[2]}

					if len(args) >= 5 {
						option := strings.ToUpper(args[3])
						res, err := strconv.Atoi(args[4])

						if err == nil {
							if option == "PX" {
								item.expiresAt = time.Now().Add(time.Duration(res) * time.Millisecond)
							} else if option == "EX" {
								item.expiresAt = time.Now().Add(time.Duration(res) * time.Second)
							}
						}
					}

					mu.Lock()
					store[args[1]] = item
					mu.Unlock()

					_, err = conn.Write([]byte("+OK\r\n"))
					if err != nil {
						return
					}
				}

			case "GET":
				if len(args) >= 2 {
					mu.Lock()
					item, ok := store[args[1]]

					if ok && !item.expiresAt.IsZero() && time.Now().After(item.expiresAt) {
						delete(store, args[1])
						ok = false
					}
					mu.Unlock()

					if ok {
						resp := fmt.Sprintf("$%d\r\n%s\r\n", len(item.val), item.val)
						_, err = conn.Write([]byte(resp))
					} else {
						_, err = conn.Write([]byte("$-1\r\n"))
					}

					if err != nil {
						return
					}
				}

			case "RPUSH":
				if len(args) >= 3 {
					mu.Lock()
					handedOff := 0
					var remaining []string

					for _, elm := range args[2:] {
						if len(waiters[args[1]]) > 0 {
							ch := waiters[args[1]][0]
							waiters[args[1]] = waiters[args[1]][1:]
							if len(waiters[args[1]]) == 0 {
								delete(waiters, args[1])
							}
							ch <- elm
							handedOff++
						} else {
							remaining = append(remaining, elm)
						}
					}

					if len(remaining) > 0 {
						lists[args[1]] = append(lists[args[1]], remaining...)
					}
					
					appendList := len(lists[args[1]]) + handedOff
					mu.Unlock()

					resp := fmt.Sprintf(":%d\r\n", appendList)
					_, err = conn.Write([]byte(resp))
					if err != nil {
						return
					}
				}

			case "LPUSH":
				if len(args) >= 3 {
					mu.Lock()
					
					handedOff := 0
					var remaining []string

					for _, elm := range args[2:] {
						if len(waiters[args[1]]) > 0 {
							ch := waiters[args[1]][0]
							waiters[args[1]] = waiters[args[1]][1:]
							if len(waiters[args[1]]) == 0 {
								delete(waiters, args[1])
							}
							ch <- elm
							handedOff++
						} else {
							remaining = append(remaining, elm)
						}
					}

					if len(remaining) > 0 {
						slices.Reverse(remaining)
						lists[args[1]] = append(remaining, lists[args[1]]...)
					}

					appendList := len(lists[args[1]]) + handedOff
					mu.Unlock()

					resp := fmt.Sprintf(":%d\r\n", appendList)
					_, err = conn.Write([]byte(resp))
					if err != nil {
						return
					}
				}

			case "LRANGE":
				if len(args) >= 4 {
					start, err := strconv.Atoi(args[2])
					if err != nil {
						return
					}

					stop, err := strconv.Atoi(args[3])
					if err != nil {
						return
					}

					mu.RLock()
					s, ok := lists[args[1]]

					if !ok {
						mu.RUnlock()
						conn.Write([]byte("*0\r\n"))
						continue
					}

					// Convert negative indexes relative to the length of the list
					if start < 0 {
						start = len(s) + start
						if start < 0 {
							start = 0
						}
					}
					
					if stop < 0 {
						stop = len(s) + stop
					}

					// Clamp out-of-range bounds
					if stop >= len(s) {
						stop = len(s) - 1
					}

					if start >= len(s) || start > stop {
						conn.Write([]byte("*0\r\n"))
						continue
					}

					sub := s[start:stop + 1]
					mu.RUnlock()
					resp := fmt.Sprintf("*%d\r\n", len(sub))

					for _, item := range sub {
						resp += fmt.Sprintf("$%d\r\n%s\r\n", len(item), item)
					}

					_, err = conn.Write([]byte(resp))
					if err != nil {
						return
					}
				}

			case "LLEN":
				if len(args) >= 2 {
					mu.RLock()
					llen := len(lists[args[1]])
					mu.RUnlock()

					resp := fmt.Sprintf(":%d\r\n", llen)
					_, err = conn.Write([]byte(resp))
					if err != nil {
						return
					}
				}

			case "LPOP":
				if len(args) >= 2 {
					// Single-element mode: LPOP <key>
					if len(args) == 2 {
						mu.Lock()
						s, ok := lists[args[1]]
						if !ok || len(s) == 0 {
							mu.Unlock()
							_, err = conn.Write([]byte("$-1\r\n"))
							if err != nil {
								return
							}
							continue
						}

						pop, remaining := s[0], s[1:]
						if len(remaining) == 0 {
							delete(lists, args[1])
						} else {
							lists[args[1]] = remaining
						}
						mu.Unlock()

						resp := fmt.Sprintf("$%d\r\n%s\r\n", len(pop), pop)
						_, err = conn.Write([]byte(resp))
						if err != nil {
							return
						}
						continue
					}

					// Multi-element mode: LPOP <key> <count>
					count, err := strconv.Atoi(args[2])
					if err != nil || count < 0 {
						_, err = conn.Write([]byte("-ERR value is not an integer or out of range\r\n"))
						if err != nil {
							return
						}
						continue
					}

					mu.Lock()
					s, ok := lists[args[1]]
					if !ok || len(s) == 0 {
						mu.Unlock()
						_, err = conn.Write([]byte("*-1\r\n"))
						if err != nil {
							return
						}
						continue
					}

					if count > len(s) {
						count = len(s)
					}

					popped := s[:count]
					remaining := s[count:]

					if len(remaining) == 0 {
						delete(lists, args[1])
					} else {
						lists[args[1]] = remaining
					}
					mu.Unlock()

					var sb strings.Builder
					sb.WriteString(fmt.Sprintf("*%d\r\n", len(popped)))
					for _, item := range popped {
						sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(item), item))
					}

					_, err = conn.Write([]byte(sb.String()))
					if err != nil {
						return
					}
				}

			case "BLPOP":
				if len(args) >= 3 {
					sec, err := strconv.ParseFloat(args[2], 64)
					if err != nil || sec < 0 {
						_, err = conn.Write([]byte("-ERR invalid\r\n"))
						if err != nil {
							return
						}
						continue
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
					} else {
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
									_, err = conn.Write([]byte("*-1\r\n"))
									if err != nil {
										return
									}
									continue
								}
							}
						}
					}

					resp := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(args[1]), args[1], len(popped), popped)
						_, err = conn.Write([]byte(resp))
						if err != nil {
							return
						}
						continue
				}

			default:
				_, err = conn.Write([]byte("-ERR unknown command\r\n"))
				if err != nil {
					return
				}
		}
	}
}

func main() {
	l, err := net.Listen("tcp", "0.0.0.0:6379")
	if err != nil {
		fmt.Println("Failed to bind to port 6379")
		os.Exit(1)
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error accepting connection: ", err.Error())
			os.Exit(1)
		}

		go handleConnection(conn)	
	}
}

