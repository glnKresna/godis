package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"

	"github.com/glnkresna/godis/internal/server"
	"github.com/glnkresna/godis/internal/store"
)

func main() {
	cfg, err := server.ParseConfig(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to parse flags: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	s := store.NewStore()
	if err := server.LoadRDB(cfg, s); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to load RDB file: %v\n", err)
		os.Exit(1)
	}
	hub := server.NewReplicaHub()

	addr := net.JoinHostPort("0.0.0.0", strconv.Itoa(cfg.Port))
	l, err := net.Listen("tcp", addr)
	if err != nil {
		fmt.Printf("Failed to bind to port %d\n", cfg.Port)
		os.Exit(1)
	}

	go func() {
		<-ctx.Done()
		_ = l.Close()
	}()

	var wg sync.WaitGroup
	if cfg.Role == "slave" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			server.StartReplica(ctx, cfg, s)
		}()
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				wg.Wait()
				return
			}

			fmt.Println("Error accepting connection:", err.Error())
			continue
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			server.HandleConnection(ctx, conn, s, cfg, hub)
		}()
	}
}
