package server

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/glnkresna/godis/internal/resp"
	"github.com/glnkresna/godis/internal/store"
)

const (
	defaultPort         = 6379
	defaultMasterReplID = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"
	emptyRDBHex         = "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2"
)

var emptyRDB = mustDecodeHex(emptyRDBHex)

func mustDecodeHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(fmt.Sprintf("invalid hardcoded empty RDB hex: %v", err))
	}
	return b
}

// encodeRDBPayload frames raw RDB bytes as "$<len>\r\n<bytes>" with no trailing CRLF.
func encodeRDBPayload(data []byte) []byte {
	header := fmt.Sprintf("$%d\r\n", len(data))
	out := make([]byte, len(header)+len(data))
	copy(out, header)
	copy(out[len(header):], data)
	return out
}

func isFullResync(cmdArgs []string, val resp.RespValue) bool {
	return len(cmdArgs) > 0 &&
		strings.ToUpper(cmdArgs[0]) == "PSYNC" &&
		val.Type() == resp.TypeSimpleString &&
		strings.HasPrefix(val.Str(), "FULLRESYNC ")
}

func isWriteCommand(args []string) bool {
	if len(args) == 0 {
		return false
	}
	switch strings.ToUpper(args[0]) {
	case "SET", "DEL", "INCR", "RPUSH", "LPUSH", "LPOP", "RPOP":
		return true
	default:
		return false
	}
}

var getAckPayload = resp.EncodeRESP(resp.BulkArray([]string{"REPLCONF", "GETACK", "*"}))

func isReplConfAck(args []string) bool {
	return len(args) == 3 &&
		strings.ToUpper(args[0]) == "REPLCONF" &&
		strings.ToUpper(args[1]) == "ACK"
}

type replicaConn struct {
	mu        sync.Mutex
	conn      net.Conn
	ackOffset int64 // guarded by ReplicaHub.mu
}

func (rc *replicaConn) write(payload []byte) error {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	_, err := rc.conn.Write(payload)
	return err
}

type ReplicaHub struct {
	mu              sync.RWMutex
	replicas        map[*replicaConn]struct{}
	masterOffset    int64
	lastWriteOffset int64
	notifyCh        chan struct{}
}

func NewReplicaHub() *ReplicaHub {
	return &ReplicaHub{
		replicas: make(map[*replicaConn]struct{}),
		notifyCh: make(chan struct{}),
	}
}

// broadcast wakes all goroutines blocked in WAIT.
// Caller must hold h.mu.Lock().
func (h *ReplicaHub) broadcast() {
	close(h.notifyCh)
	h.notifyCh = make(chan struct{})
}

func (h *ReplicaHub) register(conn net.Conn) *replicaConn {
	rc := &replicaConn{conn: conn}
	h.mu.Lock()
	h.replicas[rc] = struct{}{}
	h.mu.Unlock()
	return rc
}

func (h *ReplicaHub) unregister(rc *replicaConn) {
	if h == nil || rc == nil {
		return
	}
	h.mu.Lock()
	if _, ok := h.replicas[rc]; ok {
		delete(h.replicas, rc)
		h.broadcast()
	}
	h.mu.Unlock()
}

func (h *ReplicaHub) count() int {
	if h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.replicas)
}

func (h *ReplicaHub) recordAck(rc *replicaConn, offset int64) {
	if h == nil || rc == nil {
		return
	}
	h.mu.Lock()
	if offset > rc.ackOffset {
		rc.ackOffset = offset
		h.broadcast()
	}
	h.mu.Unlock()
}

// countSyncedLocked returns the number of connected replicas whose ackOffset
// has reached or passed targetOffset. Caller must hold h.mu.
func (h *ReplicaHub) countSyncedLocked(targetOffset int64) int {
	synced := 0
	for rc := range h.replicas {
		if rc.ackOffset >= targetOffset {
			synced++
		}
	}
	return synced
}

// broadcastRaw writes payload to targets without holding h.mu.
func (h *ReplicaHub) broadcastRaw(targets []*replicaConn, payload []byte) {
	for _, rc := range targets {
		if err := rc.write(payload); err != nil {
			h.unregister(rc)
		}
	}
}

func (h *ReplicaHub) snapshotTargetsLocked() []*replicaConn {
	targets := make([]*replicaConn, 0, len(h.replicas))
	for rc := range h.replicas {
		targets = append(targets, rc)
	}
	return targets
}

func (h *ReplicaHub) propagate(args []string) {
	if h == nil {
		return
	}
	payload := resp.EncodeRESP(resp.BulkArray(args))

	h.mu.Lock()
	if len(h.replicas) == 0 {
		h.mu.Unlock()
		return
	}
	h.masterOffset += int64(len(payload))
	h.lastWriteOffset = h.masterOffset
	targets := h.snapshotTargetsLocked()
	h.mu.Unlock()

	h.broadcastRaw(targets, payload)
}

func (h *ReplicaHub) wait(ctx context.Context, numReplicas int, timeout time.Duration) int {
	if h == nil {
		return 0
	}

	h.mu.Lock()
	total := len(h.replicas)
	targetOffset := h.lastWriteOffset
	if total == 0 {
		h.mu.Unlock()
		return 0
	}
	if targetOffset == 0 {
		h.mu.Unlock()
		return total
	}
	if synced := h.countSyncedLocked(targetOffset); synced >= numReplicas {
		h.mu.Unlock()
		return synced
	}
	// Advance masterOffset by the GETACK payload length so subsequent writes
	// account for the GETACK bytes that replicas also add to their offset.
	h.masterOffset += int64(len(getAckPayload))
	targets := h.snapshotTargetsLocked()
	ch := h.notifyCh
	h.mu.Unlock()

	h.broadcastRaw(targets, getAckPayload)

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		h.mu.RLock()
		synced := h.countSyncedLocked(targetOffset)
		ch = h.notifyCh
		h.mu.RUnlock()
		if synced >= numReplicas {
			return synced
		}

		select {
		case <-ch:
		case <-timer.C:
			h.mu.RLock()
			synced = h.countSyncedLocked(targetOffset)
			h.mu.RUnlock()
			return synced
		case <-ctx.Done():
			h.mu.RLock()
			synced = h.countSyncedLocked(targetOffset)
			h.mu.RUnlock()
			return synced
		}
	}
}

type ServerConfig struct {
	Port             int
	Role             string
	masterHost       string
	masterPort       int
	masterReplID     string
	masterReplOffset int64
	dir              string
	dbfilename       string
}

func ParseConfig(args []string) (ServerConfig, error) {
	fs := flag.NewFlagSet("redis-server", flag.ContinueOnError)
	port := fs.Int("port", defaultPort, "TCP port to listen on")
	replicaOf := fs.String("replicaof", "", "replicate from '<master_host> <master_port>'")
	dir := fs.String("dir", "", "directory where the RDB file is stored")
	dbfilename := fs.String("dbfilename", "", "name of the RDB file")

	if err := fs.Parse(args); err != nil {
		return ServerConfig{}, err
	}
	if *port < 1 || *port > 65535 {
		return ServerConfig{}, fmt.Errorf("invalid port %d: must be between 1 and 65535", *port)
	}

	cfg := ServerConfig{
		Port:       *port,
		Role:       "master",
		dir:        *dir,
		dbfilename: *dbfilename,
	}
	if *replicaOf != "" {
		host, masterPort, err := parseReplicaOf(*replicaOf)
		if err != nil {
			return ServerConfig{}, err
		}
		cfg.Role = "slave"
		cfg.masterHost = host
		cfg.masterPort = masterPort
	} else {
		cfg.masterReplID = defaultMasterReplID
	}

	return cfg, nil
}

func parseReplicaOf(raw string) (string, int, error) {
	parts := strings.Fields(raw)
	if len(parts) != 2 {
		return "", 0, fmt.Errorf("invalid --replicaof value %q: expected '<host> <port>'", raw)
	}
	port, err := strconv.Atoi(parts[1])
	if err != nil || port < 1 || port > 65535 {
		return "", 0, fmt.Errorf("invalid master port %q: must be between 1 and 65535", parts[1])
	}
	return parts[0], port, nil
}

func (c ServerConfig) replicationInfo() string {
	if c.Role != "master" {
		return "role:" + c.Role
	}
	return fmt.Sprintf(
		"role:%s\r\nmaster_replid:%s\r\nmaster_repl_offset:%d",
		c.Role,
		c.masterReplID,
		c.masterReplOffset,
	)
}

func writeRESPCommand(w io.Writer, args ...string) error {
	_, err := w.Write(resp.EncodeRESP(resp.BulkArray(args)))
	return err
}

func sendHandshakeCmd(w io.Writer, r *bufio.Reader, args ...string) (string, error) {
	if err := writeRESPCommand(w, args...); err != nil {
		return "", err
	}
	return resp.ReadCRLFLine(r)
}

func runHandshake(conn net.Conn, reader *bufio.Reader, cfg ServerConfig) error {
	steps := [][]string{
		{"PING"},
		{"REPLCONF", "listening-port", strconv.Itoa(cfg.Port)},
		{"REPLCONF", "capa", "psync2"},
		{"PSYNC", "?", "-1"},
	}
	for _, args := range steps {
		if _, err := sendHandshakeCmd(conn, reader, args...); err != nil {
			return fmt.Errorf("%s: %w", args[0], err)
		}
	}
	return nil
}

// readRDBPayload consumes the master's "$<len>\r\n<raw_bytes>" snapshot
// (with no trailing CRLF) from the shared bufio.Reader so any following
// propagated commands remain buffered for resp.ParseWithCount.
func readRDBPayload(r *bufio.Reader) error {
	line, err := resp.ReadCRLFLine(r)
	if err != nil {
		return err
	}
	if len(line) == 0 || line[0] != '$' {
		return resp.ProtocolError("expected '$' for RDB length")
	}
	rdbLen, err := resp.ParseStrictLength(line[1:], resp.MaxBulkLen)
	if err != nil {
		return resp.ProtocolError("invalid RDB length")
	}
	if _, err := io.CopyN(io.Discard, r, int64(rdbLen)); err != nil {
		return err
	}
	return nil
}

func isReplConfGetAck(args []string) bool {
	return len(args) >= 2 &&
		strings.ToUpper(args[0]) == "REPLCONF" &&
		strings.ToUpper(args[1]) == "GETACK"
}

func StartReplica(ctx context.Context, cfg ServerConfig, s *store.Store) {
	addr := net.JoinHostPort(cfg.masterHost, strconv.Itoa(cfg.masterPort))
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		fmt.Printf("Failed to connect to master at %s: %v\n", addr, err)
		return
	}
	defer conn.Close()

	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	reader := bufio.NewReader(conn)
	if err := runHandshake(conn, reader, cfg); err != nil {
		if ctx.Err() == nil && !errors.Is(err, io.EOF) {
			fmt.Printf("Replication handshake failed: %v\n", err)
		}
		return
	}
	if err := readRDBPayload(reader); err != nil {
		if ctx.Err() == nil && !errors.Is(err, io.EOF) {
			fmt.Printf("Failed to read RDB payload from master: %v\n", err)
		}
		return
	}

	var offset int64
	for {
		args, n, err := resp.ParseWithCount(reader)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, io.EOF) {
				fmt.Printf("Failed to read propagated command from master: %v\n", err)
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		if isReplConfGetAck(args) {
			if err := writeRESPCommand(conn, "REPLCONF", "ACK", strconv.FormatInt(offset, 10)); err != nil {
				if ctx.Err() == nil {
					fmt.Printf("Failed to send REPLCONF ACK to master: %v\n", err)
				}
				return
			}
			offset += n
			continue
		}
		_ = executeCommand(ctx, args, s, cfg, nil)
		offset += n
	}
}
