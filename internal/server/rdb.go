package server

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/glnkresna/godis/internal/resp"
	"github.com/glnkresna/godis/internal/store"
)

func (c ServerConfig) configParam(name string) (string, bool) {
	switch strings.ToLower(name) {
	case "dir":
		return c.dir, true
	case "dbfilename":
		return c.dbfilename, true
	default:
		return "", false
	}
}

func handleConfig(args []string, cfg ServerConfig) resp.RespValue {
	if len(args) < 2 {
		return resp.ErrResponse("wrong number of arguments for 'config' command")
	}

	switch strings.ToUpper(args[1]) {
	case "GET":
		if len(args) < 3 {
			return resp.ErrResponse("wrong number of arguments for 'config|get' command")
		}
		pairs := make([]string, 0, (len(args)-2)*2)
		for _, param := range args[2:] {
			if val, ok := cfg.configParam(param); ok {
				pairs = append(pairs, param, val)
			}
		}
		return resp.BulkArray(pairs)
	default:
		return resp.ErrResponse(fmt.Sprintf("unknown subcommand '%s'", args[1]))
	}
}

const (
	rdbOpAux          byte = 0xFA
	rdbOpResizeDB     byte = 0xFB
	rdbOpExpireTimeMS byte = 0xFC
	rdbOpExpireTime   byte = 0xFD
	rdbOpSelectDB     byte = 0xFE
	rdbOpEOF          byte = 0xFF

	rdbTypeString byte = 0x00

	rdbEncInt8  byte = 0
	rdbEncInt16 byte = 1
	rdbEncInt32 byte = 2
	rdbEncLZF   byte = 3
)

func LoadRDB(cfg ServerConfig, s *store.Store) error {
	if cfg.dir == "" || cfg.dbfilename == "" {
		return nil
	}
	fullPath := filepath.Join(cfg.dir, cfg.dbfilename)
	f, err := os.Open(fullPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open RDB %s: %w", fullPath, err)
	}
	defer f.Close()

	return parseRDB(bufio.NewReader(f), s)
}

func parseRDB(r *bufio.Reader, s *store.Store) error {
	header := make([]byte, 9)
	if _, err := io.ReadFull(r, header); err != nil {
		return fmt.Errorf("read RDB header: %w", err)
	}
	if string(header[:5]) != "REDIS" {
		return fmt.Errorf("invalid RDB magic: %q", string(header[:5]))
	}

	var expiresAt time.Time
	now := time.Now()

	for {
		op, err := r.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("read RDB opcode: %w", err)
		}

		switch op {
		case rdbOpEOF:
			return nil

		case rdbOpAux:
			if _, err := readRDBString(r); err != nil {
				return fmt.Errorf("read RDB aux key: %w", err)
			}
			if _, err := readRDBString(r); err != nil {
				return fmt.Errorf("read RDB aux value: %w", err)
			}

		case rdbOpSelectDB:
			if _, _, err := readRDBLength(r); err != nil {
				return fmt.Errorf("read RDB db index: %w", err)
			}

		case rdbOpResizeDB:
			if _, _, err := readRDBLength(r); err != nil {
				return fmt.Errorf("read RDB hash table size: %w", err)
			}
			if _, _, err := readRDBLength(r); err != nil {
				return fmt.Errorf("read RDB expire table size: %w", err)
			}

		case rdbOpExpireTimeMS:
			var buf [8]byte
			if _, err := io.ReadFull(r, buf[:]); err != nil {
				return fmt.Errorf("read RDB expire ms: %w", err)
			}
			expiresAt = time.UnixMilli(int64(binary.LittleEndian.Uint64(buf[:])))

		case rdbOpExpireTime:
			var buf [4]byte
			if _, err := io.ReadFull(r, buf[:]); err != nil {
				return fmt.Errorf("read RDB expire sec: %w", err)
			}
			expiresAt = time.Unix(int64(binary.LittleEndian.Uint32(buf[:])), 0)

		case rdbTypeString:
			key, err := readRDBString(r)
			if err != nil {
				return fmt.Errorf("read RDB key: %w", err)
			}
			val, err := readRDBString(r)
			if err != nil {
				return fmt.Errorf("read RDB value for key %q: %w", key, err)
			}
			if expiresAt.IsZero() || expiresAt.After(now) {
				s.SetWithExpiry(key, val, expiresAt)
			}
			expiresAt = time.Time{}

		default:
			return fmt.Errorf("unsupported RDB value type 0x%02x", op)
		}
	}
}

// readRDBLength decodes a size-encoded RDB integer. When isEncoded is true,
// the returned value is the special string encoding format (bits 0..5).
func readRDBLength(r *bufio.Reader) (uint64, bool, error) {
	b, err := r.ReadByte()
	if err != nil {
		return 0, false, err
	}

	switch b >> 6 {
	case 0:
		return uint64(b & 0x3F), false, nil
	case 1:
		b2, err := r.ReadByte()
		if err != nil {
			return 0, false, err
		}
		return uint64(b&0x3F)<<8 | uint64(b2), false, nil
	case 2:
		if b == 0x80 {
			var buf [4]byte
			if _, err := io.ReadFull(r, buf[:]); err != nil {
				return 0, false, err
			}
			return uint64(binary.BigEndian.Uint32(buf[:])), false, nil
		}
		if b == 0x81 {
			var buf [8]byte
			if _, err := io.ReadFull(r, buf[:]); err != nil {
				return 0, false, err
			}
			return binary.BigEndian.Uint64(buf[:]), false, nil
		}
		return 0, false, fmt.Errorf("invalid RDB length prefix 0x%02x", b)
	default:
		return uint64(b & 0x3F), true, nil
	}
}

func readRDBString(r *bufio.Reader) (string, error) {
	length, isEncoded, err := readRDBLength(r)
	if err != nil {
		return "", err
	}
	if !isEncoded {
		if length > resp.MaxBulkLen {
			return "", fmt.Errorf("RDB string length %d exceeds limit", length)
		}
		buf := make([]byte, length)
		if _, err := io.ReadFull(r, buf); err != nil {
			return "", err
		}
		return string(buf), nil
	}

	switch byte(length) {
	case rdbEncInt8:
		b, err := r.ReadByte()
		if err != nil {
			return "", err
		}
		return strconv.FormatInt(int64(int8(b)), 10), nil
	case rdbEncInt16:
		var buf [2]byte
		if _, err := io.ReadFull(r, buf[:]); err != nil {
			return "", err
		}
		return strconv.FormatInt(int64(int16(binary.LittleEndian.Uint16(buf[:]))), 10), nil
	case rdbEncInt32:
		var buf [4]byte
		if _, err := io.ReadFull(r, buf[:]); err != nil {
			return "", err
		}
		return strconv.FormatInt(int64(int32(binary.LittleEndian.Uint32(buf[:]))), 10), nil
	case rdbEncLZF:
		return "", errors.New("LZF-compressed RDB strings are not supported")
	default:
		return "", fmt.Errorf("unsupported RDB string encoding %d", length)
	}
}
