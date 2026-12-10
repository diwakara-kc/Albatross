package server

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	"github.com/albatross/albatross/internal/store"
	"github.com/albatross/albatross/internal/types"
)

const defaultRetryAfterSeconds int32 = 300

// Hub manages active agent sessions and dispatches server frames.
type Hub struct {
	store    *store.Store
	mu       sync.RWMutex
	sessions map[string]*Session
}

type Session struct {
	AgentID string
	Conn    net.Conn
	Enc     *json.Encoder
	SendMu  sync.Mutex
	Closed  chan struct{}
}

func NewHub(st *store.Store) *Hub {
	return &Hub{store: st, sessions: make(map[string]*Session)}
}

func (h *Hub) RegisterSession(agentID string, conn net.Conn) *Session {
	h.mu.Lock()
	defer h.mu.Unlock()
	// replace existing session if any
	if old, ok := h.sessions[agentID]; ok {
		close(old.Closed)
		_ = old.Conn.Close()
	}
	s := &Session{
		AgentID: agentID,
		Conn:    conn,
		Enc:     json.NewEncoder(conn),
		Closed:  make(chan struct{}),
	}
	h.sessions[agentID] = s
	h.store.SetOnline(agentID, true)
	return s
}

func (h *Hub) RemoveSession(agentID string, s *Session) {
	h.mu.Lock()
	defer h.mu.Unlock()
	cur, ok := h.sessions[agentID]
	if ok && cur == s {
		delete(h.sessions, agentID)
		h.store.SetOnline(agentID, false)
	}
}

func (h *Hub) GetSession(agentID string) (*Session, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	s, ok := h.sessions[agentID]
	return s, ok
}

func (s *Session) Send(frame types.ServerFrame) error {
	s.SendMu.Lock()
	defer s.SendMu.Unlock()
	_ = s.Conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	return s.Enc.Encode(frame)
}

// ServeConn handles a single agent TCP stream (newline-delimited JSON frames).
// This is a stdlib-only transport that mirrors the gRPC bidirectional stream contract.
func (h *Hub) ServeConn(conn net.Conn) {
	defer conn.Close()
	remote := conn.RemoteAddr().String()
	log.Printf("[hub] inbound connection from %s", remote)

	scanner := bufio.NewScanner(conn)
	// allow larger frames (snapshots)
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, 4*1024*1024)

	var (
		session      *Session
		agentID      string
		registered   bool
		admitted     bool
		retryAfter   = defaultRetryAfterSeconds
	)

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var frame types.AgentFrame
		if err := json.Unmarshal(line, &frame); err != nil {
			log.Printf("[hub] %s invalid frame: %v", remote, err)
			return
		}
		if frame.AgentID == "" && frame.Register != nil {
			frame.AgentID = frame.Register.AgentID
		}
		if frame.AgentID == "" {
			log.Printf("[hub] %s missing agent_id", remote)
			return
		}
		agentID = frame.AgentID

		// First frame must be registration.
		if !registered {
			if frame.Register == nil {
				_ = sendDirect(conn, types.ServerFrame{RegisterAck: &types.RegisterAck{
					Accepted: false, Status: types.AdmissionRejected,
					Message: "first frame must be register", RetryAfterSeconds: retryAfter,
				}})
				return
			}
			ack, accepted, ra := h.handleRegister(frame.AgentID, *frame.Register)
			if err := sendDirect(conn, types.ServerFrame{RegisterAck: &ack}); err != nil {
				log.Printf("[hub] %s send register ack error: %v", agentID, err)
				return
			}
			registered = true
			admitted = accepted
			retryAfter = ra
			if !accepted {
				log.Printf("[hub] agent %s not admitted (status=%s); closing with retry_after=%ds", agentID, ack.Status, ra)
				return
			}
			session = h.RegisterSession(agentID, conn)
			defer h.RemoveSession(agentID, session)
			log.Printf("[hub] agent %s accepted and session active", agentID)
			continue
		}

		// Post-registration frames require admission.
		if !admitted {
			log.Printf("[hub] agent %s sent frame while not admitted; dropping", agentID)
			return
		}

		if frame.Heartbeat != nil {
			h.store.TouchHeartbeat(agentID, *frame.Heartbeat)
			// optional pong/ack not required; heartbeat keeps session fresh
			continue
		}
		if frame.Snapshot != nil {
			// Admission gate: only accepted agents should reach here; snapshots are accepted.
			rec, ok := h.store.GetAgent(agentID)
			if !ok || rec.AdmissionStatus != types.AdmissionAccepted {
				log.Printf("[hub] dropping snapshot from non-accepted agent %s", agentID)
				_ = session.Send(types.ServerFrame{RequestID: "snapshot-gate", RegisterAck: &types.RegisterAck{
					Accepted: false, Status: types.AdmissionRejected,
					Message: "agent not accepted for data ingestion", RetryAfterSeconds: retryAfter,
				}})
				return
			}
			log.Printf("[hub] snapshot from %s: resources=%d ts=%s", agentID, len(frame.Snapshot.Resources), frame.Snapshot.Timestamp)
			continue
		}
		if frame.ConfigAck != nil {
			log.Printf("[hub] config ack from %s: update=%s applied=%v version=%d err=%s",
				agentID, frame.ConfigAck.UpdateID, frame.ConfigAck.Applied, frame.ConfigAck.ConfigVersion, frame.ConfigAck.Error)
			continue
		}
		if frame.CommandAck != nil {
			log.Printf("[hub] command ack from %s: req=%s success=%v msg=%s", agentID, frame.CommandAck.RequestID, frame.CommandAck.Success, frame.CommandAck.Message)
			continue
		}
	}

	if err := scanner.Err(); err != nil && !errors.Is(err, io.EOF) {
		log.Printf("[hub] stream error agent=%s: %v", agentID, err)
	}
	if agentID != "" {
		log.Printf("[hub] connection closed agent=%s", agentID)
	}
}

func (h *Hub) handleRegister(agentID string, reg types.AgentRegister) (types.RegisterAck, bool, int32) {
	reg.AgentID = agentID
	clusterNode := reg.Cluster + "/" + reg.NodeName

	if blocked, entry := h.store.IsBlocked(agentID, reg.Properties.NodeIP, clusterNode); blocked {
		// Ensure record exists for visibility, then mark blocked.
		_, _, _ = h.store.UpsertRegistration(reg)
		_, _ = h.store.SetAdmission(agentID, types.AdmissionBlocked, "blocked: "+entry.Reason, "system")
		return types.RegisterAck{
			Accepted:          false,
			Status:            types.AdmissionBlocked,
			Message:           fmt.Sprintf("agent is blocked: %s", entry.Reason),
			RetryAfterSeconds: 0, // permanent; client should not retry automatically
		}, false, 0
	}

	rec, cfg, err := h.store.UpsertRegistration(reg)
	if err != nil {
		return types.RegisterAck{Accepted: false, Status: types.AdmissionRejected, Message: "internal error", RetryAfterSeconds: defaultRetryAfterSeconds}, false, defaultRetryAfterSeconds
	}

	switch rec.AdmissionStatus {
	case types.AdmissionAccepted:
		cfgCopy := cfg
		return types.RegisterAck{
			Accepted:          true,
			Status:            types.AdmissionAccepted,
			Message:           "agent admitted",
			RetryAfterSeconds: 0,
			EffectiveFeatures: &cfgCopy,
		}, true, 0
	case types.AdmissionPending:
		return types.RegisterAck{
			Accepted:          false,
			Status:            types.AdmissionPending,
			Message:           "agent registration pending operator review; keep heartbeat or retry later",
			RetryAfterSeconds: 30, // short retry while pending (lighter than rejection)
		}, false, 30
	case types.AdmissionRejected:
		return types.RegisterAck{
			Accepted:          false,
			Status:            types.AdmissionRejected,
			Message:           "admission_rejected: " + rec.StatusReason,
			RetryAfterSeconds: defaultRetryAfterSeconds,
		}, false, defaultRetryAfterSeconds
	case types.AdmissionBlocked:
		return types.RegisterAck{
			Accepted:          false,
			Status:            types.AdmissionBlocked,
			Message:           "agent is blocked: " + rec.StatusReason,
			RetryAfterSeconds: 0,
		}, false, 0
	default:
		return types.RegisterAck{Accepted: false, Status: types.AdmissionPending, Message: "pending review", RetryAfterSeconds: 30}, false, 30
	}
}

func sendDirect(conn net.Conn, frame types.ServerFrame) error {
	_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	return json.NewEncoder(conn).Encode(frame)
}

// PushConfigUpdate sends a dynamic feature config update to an online agent.
func (h *Hub) PushConfigUpdate(agentID string, cfg types.FeatureGatewayConfig, actor, reason string) error {
	sess, ok := h.GetSession(agentID)
	if !ok {
		return fmt.Errorf("agent %s is not online", agentID)
	}
	return sess.Send(types.ServerFrame{
		RequestID: fmt.Sprintf("cfg-%d", time.Now().UnixNano()),
		ConfigUpdate: &types.ConfigUpdateCommand{
			UpdateID:  fmt.Sprintf("upd-%d", cfg.ConfigVersion),
			Features:  cfg,
			AppliedBy: actor,
			Reason:    reason,
		},
	})
}

// DisconnectAgent force-closes an active session (used for reject/block actions).
func (h *Hub) DisconnectAgent(agentID string, reason string) {
	h.mu.RLock()
	sess, ok := h.sessions[agentID]
	h.mu.RUnlock()
	if !ok {
		return
	}
	log.Printf("[hub] disconnecting agent %s: %s", agentID, reason)
	_ = sess.Conn.Close()
}
