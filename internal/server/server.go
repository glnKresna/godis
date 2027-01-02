package server

import (
	"bufio"
	"context"
	"errors"
	"net"
	"strconv"

	"github.com/glnkresna/godis/internal/resp"
	"github.com/glnkresna/godis/internal/store"
)

type parsedCommand struct {
	args []string
	err  error
}

func HandleConnection(ctx context.Context, conn net.Conn, s *store.Store, cfg ServerConfig, hub *ReplicaHub) {
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer conn.Close()

	var rc *replicaConn
	defer func() {
		hub.unregister(rc)
	}()

	go func() {
		<-connCtx.Done()
		_ = conn.Close()
	}()

	reader := bufio.NewReader(conn)
	cmdCh := make(chan parsedCommand)
	tx := newTxState()

	go func() {
		defer close(cmdCh)
		for {
			args, err := resp.ParseRESP(reader)
			if err != nil {
				cancel()
				select {
				case cmdCh <- parsedCommand{err: err}:
				default:
				}
				return
			}
			select {
			case cmdCh <- parsedCommand{args: args}:
			case <-connCtx.Done():
				return
			}
		}
	}()

	for {
		select {
		case <-connCtx.Done():
			return

		case cmd, ok := <-cmdCh:
			if !ok {
				return
			}
			if cmd.err != nil {
				var protoErr resp.ProtocolError
				if errors.As(cmd.err, &protoErr) {
					_, _ = conn.Write(resp.EncodeRESP(resp.ErrResponse("Protocol error: " + protoErr.Error())))
				}
				return
			}
			if len(cmd.args) == 0 {
				continue
			}
			if rc != nil && isReplConfAck(cmd.args) {
				if offset, err := strconv.ParseInt(cmd.args[2], 10, 64); err == nil {
					hub.recordAck(rc, offset)
				}
				continue
			}

			wasInMulti := tx.inMulti
			val := tx.handle(connCtx, cmd.args, s, cfg, hub)
			if connCtx.Err() != nil {
				return
			}
			if _, err := conn.Write(resp.EncodeRESP(val)); err != nil {
				return
			}
			if isFullResync(cmd.args, val) {
				if _, err := conn.Write(encodeRDBPayload(emptyRDB)); err != nil {
					return
				}
				rc = hub.register(conn)
				continue
			}
			if !wasInMulti && val.Type() != resp.TypeError && isWriteCommand(cmd.args) {
				hub.propagate(cmd.args)
			}
		}
	}
}
