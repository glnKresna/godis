package server

import (
	"bufio"
	"context"
	"errors"
	"net"

	"github.com/glnkresna/godis/internal/resp"
	"github.com/glnkresna/godis/internal/store"
)

type parsedCommand struct {
	args []string
	err  error
}

func HandleConnection(ctx context.Context, conn net.Conn, s *store.Store) {
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer conn.Close()

	go func() {
		<-connCtx.Done()
		_ = conn.Close()
	}()

	reader := bufio.NewReader(conn)
	cmdCh := make(chan parsedCommand)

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

			val := executeCommand(connCtx, cmd.args, s)
			if connCtx.Err() != nil {
				return
			}
			if _, err := conn.Write(resp.EncodeRESP(val)); err != nil {
				return
			}
		}
	}
}