package server

import (
	"context"
	"slices"
	"strings"

	"github.com/glnkresna/godis/internal/resp"
	"github.com/glnkresna/godis/internal/store"
)

type txState struct {
	inMulti bool
	queue   [][]string
	watched map[string]uint64
}

func newTxState() *txState {
	return &txState{}
}

func (tx *txState) handle(ctx context.Context, args []string, s *store.Store, cfg ServerConfig, hub *ReplicaHub) resp.RespValue {
	switch strings.ToUpper(args[0]) {
	case "MULTI":
		return tx.multi(args)
	case "EXEC":
		return tx.exec(ctx, args, s, cfg, hub)
	case "DISCARD":
		return tx.discard(args)
	case "WATCH":
		return tx.watch(args, s)
	case "UNWATCH":
		return tx.unwatch(args)
	default:
		if tx.inMulti {
			return tx.enqueue(args)
		}
		return executeCommand(ctx, args, s, cfg, hub)
	}
}

func (tx *txState) enqueue(args []string) resp.RespValue {
	tx.queue = append(tx.queue, slices.Clone(args))
	return resp.SimpleString("QUEUED")
}

func (tx *txState) multi(args []string) resp.RespValue {
	if len(args) != 1 {
		return resp.ErrResponse("wrong number of arguments for 'multi' command")
	}
	if tx.inMulti {
		return resp.ErrResponse("MULTI calls can not be nested")
	}

	tx.inMulti = true
	tx.queue = nil
	return resp.SimpleString("OK")
}

func (tx *txState) reset() {
	tx.inMulti = false
	tx.queue = nil
	tx.watched = nil
}

func (tx *txState) exec(ctx context.Context, args []string, s *store.Store, cfg ServerConfig, hub *ReplicaHub) resp.RespValue {
	if len(args) != 1 {
		return resp.ErrResponse("wrong number of arguments for 'exec' command")
	}

	if !tx.inMulti {
		return resp.ErrResponse("EXEC without MULTI")
	}

	queued := tx.queue
	watched := tx.watched
	tx.reset()

	if s.AnyModified(watched) {
		return resp.NullArray()
	}

	results := make([]resp.RespValue, len(queued))
	for i, cmdArgs := range queued {
		results[i] = executeCommand(ctx, cmdArgs, s, cfg, hub)
	}
	return resp.Array(results)
}

func (tx *txState) discard(args []string) resp.RespValue {
	if len(args) != 1 {
		return resp.ErrResponse("wrong number of arguments for 'discard' command")
	}

	if !tx.inMulti {
		return resp.ErrResponse("DISCARD without MULTI")
	}

	tx.reset()
	return resp.SimpleString("OK")
}

func (tx *txState) watch(args []string, s *store.Store) resp.RespValue {
	if len(args) < 2 {
		return resp.ErrResponse("wrong number of arguments for 'watch' command")
	}
	if tx.inMulti {
		return resp.ErrResponse("WATCH inside MULTI is not allowed")
	}

	if tx.watched == nil {
		tx.watched = make(map[string]uint64)
	}
	for _, key := range args[1:] {
		if _, already := tx.watched[key]; !already {
			tx.watched[key] = s.KeyVersion(key)
		}
	}
	return resp.SimpleString("OK")
}

func (tx *txState) unwatch(args []string) resp.RespValue {
	if len(args) != 1 {
		return resp.ErrResponse("wrong number of arguments for 'unwatch' command")
	}

	tx.watched = nil
	return resp.SimpleString("OK")
}
