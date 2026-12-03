package main

import (
	"fmt"
	"net"
	"os"
	"bytes"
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
					str := fmt.Sprintf("$%d\r\n%s\r\n", len(args[1]), args[1])

					_, err = conn.Write([]byte(str))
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
						str := fmt.Sprintf("$%d\r\n%s\r\n", len(item.val), item.val)
						_, err = conn.Write([]byte(str))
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
					lists[args[1]] = append(lists[args[1]], args[2:]...)
					appendList := len(lists[args[1]])
					mu.Unlock()

					str := fmt.Sprintf(":%d\r\n", appendList)
					_, err = conn.Write([]byte(str))
					if err != nil {
						return
					}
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
