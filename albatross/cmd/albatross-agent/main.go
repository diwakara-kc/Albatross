package main

import (
	"log"
	"math/rand"
	"time"

	"github.com/albatross/albatross/internal/agent"
)

func main() {
	rand.Seed(time.Now().UnixNano())
	cfg := agent.DefaultConfig()
	log.Printf("[albatross-agent] starting (id=%s cluster=%s control=%s)", cfg.AgentID, cfg.Cluster, cfg.ControlAddr)
	log.Printf("[albatross-agent] egress-only mode; no inbound listeners")
	r := agent.NewRunner(cfg)
	r.Run()
}
