package main

import (
	"log"
	"net"
	"os"

	"github.com/albatross/albatross/internal/server"
	"github.com/albatross/albatross/internal/store"
)

func main() {
	grpcAddr := env("ALBATROSS_GRPC_ADDR", ":9090")
	httpAddr := env("ALBATROSS_HTTP_ADDR", ":8090")

	st := store.New()
	hub := server.NewHub(st)

	// TCP/JSON stream listener (stand-in for gRPC bidirectional stream in this demo).
	ln, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen %s: %v", grpcAddr, err)
	}
	log.Printf("[albatrossd] AgentControlService (JSON stream) listening on %s", grpcAddr)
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

	if err := server.ListenAndServeHTTP(httpAddr, st, hub); err != nil {
		log.Fatalf("http server: %v", err)
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
