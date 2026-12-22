package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/albatross/control-plane/internal/server"
	"github.com/albatross/control-plane/internal/store"
)

func main() {
	grpcAddr := env("ALBATROSS_GRPC_ADDR", ":9090")
	httpAddr := env("ALBATROSS_HTTP_ADDR", ":8090")
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Fatal("DATABASE_URL is required (Aiven PostgreSQL service URI). Example: postgres://user:pass@host:port/db?sslmode=require")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	st, err := store.NewPostgres(ctx, databaseURL)
	if err != nil {
		log.Fatalf("postgres connect: %v", err)
	}
	defer st.Close()
	log.Printf("[albatrossd] connected to PostgreSQL")

	if err := st.EnsureSchema(context.Background()); err != nil {
		log.Fatalf("apply schema: %v", err)
	}
	log.Printf("[albatrossd] schema ensured")

	hub := server.NewHub(st)

	ln, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen %s: %v", grpcAddr, err)
	}
	log.Printf("[albatrossd] AgentControlService (JSON stream / prod transport adapter) listening on %s", grpcAddr)
	log.Printf("[albatrossd] admission states: PENDING, ACCEPTED, REJECTED(300s retry), BLOCKED")

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				log.Printf("[albatrossd] accept error: %v", err)
				continue
			}
			go hub.ServeConn(conn)
		}
	}()

	// HTTP server in goroutine with graceful shutdown
	errCh := make(chan error, 1)
	go func() {
		errCh <- server.ListenAndServeHTTP(httpAddr, st, hub)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case sig := <-sigCh:
		log.Printf("[albatrossd] shutdown signal: %v", sig)
		_ = ln.Close()
	case err := <-errCh:
		log.Fatalf("http server: %v", err)
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
