package server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/glnkresna/godis/internal/resp"
	"github.com/glnkresna/godis/internal/store"
)

func executeCommand(ctx context.Context, args []string, s *store.Store, cfg ServerConfig, hub *ReplicaHub) resp.RespValue {
	switch strings.ToUpper(args[0]) {
	case "PING":
		return handlePing(args)
	case "ECHO":
		return handleEcho(args)
	case "SET":
		return handleSet(args, s)
	case "GET":
		return handleGet(args, s)
	case "DEL":
		return handleDel(args, s)
	case "RPUSH":
		return handleRPush(args, s)
	case "LPUSH":
		return handleLPush(args, s)
	case "LRANGE":
		return handleLRange(args, s)
	case "LLEN":
		return handleLLen(args, s)
	case "LPOP":
		return handleLPop(args, s)
	case "RPOP":
		return handleRPop(args, s)
	case "BLPOP":
		return handleBLPop(ctx, args, s)
	case "BRPOP":
		return handleBRPop(ctx, args, s)
	case "INCR":
		return handleIncr(args, s)
	case "INFO":
		return handleInfo(args, cfg)
	case "REPLCONF":
		return handleReplConf(args)
	case "PSYNC":
		return handlePSync(args, cfg)
	case "WAIT":
		return handleWait(ctx, args, hub)
	case "CONFIG":
		return handleConfig(args, cfg)
	case "KEYS":
		return handleKeys(args, s)
	default:
		return resp.ErrResponse(fmt.Sprintf("unknown command '%s'", args[0]))
	}
}

// --- Command Handlers ---

func handlePing(args []string) resp.RespValue {
	if len(args) >= 2 {
		return resp.BulkString(args[1])
	}
	return resp.SimpleString("PONG")
}

func handleEcho(args []string) resp.RespValue {
	if len(args) < 2 {
		return resp.ErrResponse("wrong number of arguments for 'echo' command")
	}
	return resp.BulkString(args[1])
}

func handleSet(args []string, s *store.Store) resp.RespValue {
	if len(args) < 3 {
		return resp.ErrResponse("wrong number of arguments for 'set' command")
	}

	var ttl time.Duration
	if len(args) != 3 {
		if len(args) != 5 {
			return resp.ErrResponse("syntax error")
		}

		option := strings.ToUpper(args[3])
		res, err := strconv.Atoi(args[4])
		if err != nil || res <= 0 {
			return resp.ErrResponse("invalid expire time in 'set' command")
		}

		switch option {
		case "PX":
			ttl = time.Duration(res) * time.Millisecond
		case "EX":
			ttl = time.Duration(res) * time.Second
		default:
			return resp.ErrResponse("syntax error")
		}
	}

	s.Set(args[1], args[2], ttl)
	return resp.SimpleString("OK")
}

func handleGet(args []string, s *store.Store) resp.RespValue {
	if len(args) < 2 {
		return resp.ErrResponse("wrong number of arguments for 'get' command")
	}

	val, ok, err := s.Get(args[1])
	if err != nil {
		return storeError(err)
	}
	if !ok {
		return resp.NullBulk()
	}
	return resp.BulkString(val)
}

func handleDel(args []string, s *store.Store) resp.RespValue {
	if len(args) < 2 {
		return resp.ErrResponse("wrong number of arguments for 'del' command")
	}
	return resp.Integer(s.Del(args[1:]...))
}

func handleRPush(args []string, s *store.Store) resp.RespValue {
	if len(args) < 3 {
		return resp.ErrResponse("wrong number of arguments for 'rpush' command")
	}
	n, err := s.RPush(args[1], args[2:]...)
	if err != nil {
		return storeError(err)
	}
	return resp.Integer(n)
}

func handleLPush(args []string, s *store.Store) resp.RespValue {
	if len(args) < 3 {
		return resp.ErrResponse("wrong number of arguments for 'lpush' command")
	}
	n, err := s.LPush(args[1], args[2:]...)
	if err != nil {
		return storeError(err)
	}
	return resp.Integer(n)
}

func handleLRange(args []string, s *store.Store) resp.RespValue {
	if len(args) < 4 {
		return resp.ErrResponse("wrong number of arguments for 'lrange' command")
	}

	start, err := strconv.Atoi(args[2])
	if err != nil {
		return resp.ErrResponse("value is not an integer or out of range")
	}

	stop, err := strconv.Atoi(args[3])
	if err != nil {
		return resp.ErrResponse("value is not an integer or out of range")
	}

	items, err := s.LRange(args[1], start, stop)
	if err != nil {
		return storeError(err)
	}
	return resp.BulkArray(items)
}

func handleLLen(args []string, s *store.Store) resp.RespValue {
	if len(args) < 2 {
		return resp.ErrResponse("wrong number of arguments for 'llen' command")
	}
	n, err := s.LLen(args[1])
	if err != nil {
		return storeError(err)
	}
	return resp.Integer(n)
}

func handleLPop(args []string, s *store.Store) resp.RespValue {
	if len(args) < 2 || len(args) > 3 {
		return resp.ErrResponse("wrong number of arguments for 'lpop' command")
	}

	if len(args) == 2 {
		pop, ok, err := s.LPopOne(args[1])
		if err != nil {
			return storeError(err)
		}
		if !ok {
			return resp.NullBulk()
		}
		return resp.BulkString(pop)
	}

	count, err := strconv.Atoi(args[2])
	if err != nil || count < 0 {
		return resp.ErrResponse("value is not an integer or out of range")
	}

	popped, ok, err := s.LPopMany(args[1], count)
	if err != nil {
		return storeError(err)
	}
	if !ok {
		return resp.NullArray()
	}
	return resp.BulkArray(popped)
}

func handleRPop(args []string, s *store.Store) resp.RespValue {
	if len(args) < 2 || len(args) > 3 {
		return resp.ErrResponse("wrong number of arguments for 'rpop' command")
	}

	if len(args) == 2 {
		pop, ok, err := s.RPopOne(args[1])
		if err != nil {
			return storeError(err)
		}
		if !ok {
			return resp.NullBulk()
		}
		return resp.BulkString(pop)
	}

	count, err := strconv.Atoi(args[2])
	if err != nil || count < 0 {
		return resp.ErrResponse("value is not an integer or out of range")
	}

	popped, ok, err := s.RPopMany(args[1], count)
	if err != nil {
		return storeError(err)
	}
	if !ok {
		return resp.NullArray()
	}
	return resp.BulkArray(popped)
}

func handleBLPop(ctx context.Context, args []string, s *store.Store) resp.RespValue {
	if len(args) < 3 {
		return resp.ErrResponse("wrong number of arguments for 'blpop' command")
	}

	timeoutArg := args[len(args)-1]
	sec, err := strconv.ParseFloat(timeoutArg, 64)
	if err != nil || math.IsNaN(sec) || math.IsInf(sec, 0) || sec < 0 {
		return resp.ErrResponse("timeout is not a float or out of range")
	}

	keys := args[1 : len(args)-1]
	blockForever := sec == 0
	timeout := time.Duration(sec * float64(time.Second))

	matchedKey, popped, ok, err := s.BLPop(ctx, keys, timeout, blockForever)
	if err != nil {
		return storeError(err)
	}
	if !ok {
		return resp.NullArray()
	}
	return resp.BulkArray([]string{matchedKey, popped})
}

func handleBRPop(ctx context.Context, args []string, s *store.Store) resp.RespValue {
	if len(args) < 3 {
		return resp.ErrResponse("wrong number of arguments for 'brpop' command")
	}

	timeoutArg := args[len(args)-1]
	sec, err := strconv.ParseFloat(timeoutArg, 64)
	if err != nil || math.IsNaN(sec) || math.IsInf(sec, 0) || sec < 0 {
		return resp.ErrResponse("timeout is not a float or out of range")
	}

	keys := args[1 : len(args)-1]
	blockForever := sec == 0
	timeout := time.Duration(sec * float64(time.Second))

	matchedKey, popped, ok, err := s.BRPop(ctx, keys, timeout, blockForever)
	if err != nil {
		return storeError(err)
	}
	if !ok {
		return resp.NullArray()
	}
	return resp.BulkArray([]string{matchedKey, popped})
}

func handleIncr(args []string, s *store.Store) resp.RespValue {
	if len(args) != 2 {
		return resp.ErrResponse("wrong number of arguments for 'incr' command")
	}

	n, err := s.Incr(args[1])
	if err != nil {
		return storeError(err)
	}

	return resp.Integer(int(n))
}

func handleInfo(args []string, cfg ServerConfig) resp.RespValue {
	if len(args) > 2 {
		return resp.ErrResponse("wrong number of arguments for 'info' command")
	}
	if len(args) == 1 || strings.ToLower(args[1]) == "replication" {
		return resp.BulkString(cfg.replicationInfo())
	}
	return resp.BulkString("")
}

func handleReplConf(args []string) resp.RespValue {
	if len(args) < 2 {
		return resp.ErrResponse("wrong number of arguments for 'replconf' command")
	}
	return resp.SimpleString("OK")
}

func handlePSync(args []string, cfg ServerConfig) resp.RespValue {
	if len(args) != 3 {
		return resp.ErrResponse("wrong number of arguments for 'psync' command")
	}
	return resp.SimpleString(fmt.Sprintf("FULLRESYNC %s %d", cfg.masterReplID, cfg.masterReplOffset))
}

func handleWait(ctx context.Context, args []string, hub *ReplicaHub) resp.RespValue {
	if len(args) != 3 {
		return resp.ErrResponse("wrong number of arguments for 'wait' command")
	}
	numReplicas, err := strconv.Atoi(args[1])
	if err != nil || numReplicas < 0 {
		return resp.ErrResponse("value is not an integer or out of range")
	}
	timeoutMs, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil || timeoutMs < 0 {
		return resp.ErrResponse("value is not an integer or out of range")
	}
	return resp.Integer(hub.wait(ctx, numReplicas, time.Duration(timeoutMs)*time.Millisecond))
}

func handleKeys(args []string, s *store.Store) resp.RespValue {
	if len(args) != 2 {
		return resp.ErrResponse("wrong number of arguments for 'keys' command")
	}
	return resp.BulkArray(s.Keys(args[1]))
}

func wrongTypeResponse() resp.RespValue {
	return resp.RawError(store.ErrWrongType.Error())
}

func notIntegerResponse() resp.RespValue {
	return resp.RawError(store.ErrNotInteger.Error())
}

func storeError(err error) resp.RespValue {
	if errors.Is(err, store.ErrWrongType) {
		return wrongTypeResponse()
	}
	if errors.Is(err, store.ErrNotInteger) {
		return notIntegerResponse()
	}
	return resp.ErrResponse(err.Error())
}
