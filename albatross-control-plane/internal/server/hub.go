package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	"github.com/albatross/control-plane/internal/store"
	"github.com/albatross/control-plane/internal/types"
)

const defaultRetryAfterSeconds int32 = 300

type Hub struct {
	store    *store.PostgresStore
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

func NewHub(st *store.PostgresStore) *Hub {
	return &Hub{store: st, sessions: make(map[string]*Session)}
}

func (h *Hub) RegisterSession(agentID string, conn net.Conn) *Session {
	h.mu.Lock()
	defer h.mu.Unlock()
	if old, ok := h.sessions[agentID]; ok {
		select {
		case <-old.Closed:
		default:
			close(old.Closed)
		}
		_ = old.Conn.Close()
	}
	s := &Session{AgentID: agentID, Conn: conn, Enc: json.NewEncoder(conn), Closed: make(chan struct{})}
	h.sessions[agentID] = s
	return s
}

func (h *Hub) RemoveSession(agentID string, s *Session) {
	h.mu.Lock()
	defer h.mu.Unlock()
	cur, ok := h.sessions[agentID]
	if ok && cur == s {
		delete(h.sessions, agentID)
	}
}

func (h *Hub) GetSession(agentID string) (*Session, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	s, ok := h.sessions[agentID]
	return s, ok
}

func (h *Hub) IsOnline(agentID string) bool { _, ok := h.GetSession(agentID); return ok }

func (s *Session) Send(frame types.ServerFrame) error {
	s.SendMu.Lock()
	defer s.SendMu.Unlock()
	_ = s.Conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	return s.Enc.Encode(frame)
}

func (h *Hub) ServeConn(conn net.Conn) {
	defer conn.Close()
	remote := conn.RemoteAddr().String()
	log.Printf("[hub] inbound connection from %s", remote)

	scanner := bufio.NewScanner(conn)
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, 4*1024*1024)

	var (
		session    *Session
		agentID    string
		registered bool
		admitted   bool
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

		if !registered {
			if frame.Register == nil {
				_ = sendDirect(conn, types.ServerFrame{RegisterAck: &types.RegisterAck{
					Accepted: false, Status: types.AdmissionRejected,
					Message: "first frame must be register", RetryAfterSeconds: defaultRetryAfterSeconds,
				}})
				return
			}
			ack, accepted := h.handleRegister(context.Background(), frame.AgentID, *frame.Register)
			if err := sendDirect(conn, types.ServerFrame{RegisterAck: &ack}); err != nil {
				log.Printf("[hub] %s send register ack error: %v", agentID, err)
				return
			}
			registered = true
			admitted = accepted
			if !accepted {
				log.Printf("[hub] agent %s not admitted (status=%s) retry_after=%ds", agentID, ack.Status, ack.RetryAfterSeconds)
				return
			}
			session = h.RegisterSession(agentID, conn)
			defer h.RemoveSession(agentID, session)
			log.Printf("[hub] agent %s accepted and session active", agentID)
			continue
		}

		if !admitted {
			log.Printf("[hub] agent %s sent frame while not admitted; dropping", agentID)
			return
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		switch {
		case frame.Heartbeat != nil:
			if err := h.store.TouchHeartbeat(ctx, agentID, *frame.Heartbeat); err != nil {
				log.Printf("[hub] heartbeat persist error agent=%s: %v", agentID, err)
			}
		case frame.Snapshot != nil:
			rec, ok, err := h.store.GetAgent(ctx, agentID)
			if err != nil || !ok || rec.AdmissionStatus != types.AdmissionAccepted {
				cancel()
				log.Printf("[hub] dropping snapshot from non-accepted/unknown agent %s (err=%v)", agentID, err)
				_ = session.Send(types.ServerFrame{RequestID: "snapshot-gate", RegisterAck: &types.RegisterAck{
					Accepted: false, Status: types.AdmissionRejected,
					Message: "agent not accepted for data ingestion", RetryAfterSeconds: defaultRetryAfterSeconds,
				}})
				return
			}
			if err := h.store.SaveSnapshot(ctx, agentID, *frame.Snapshot); err != nil {
				log.Printf("[hub] snapshot persist error agent=%s: %v", agentID, err)
			} else {
				log.Printf("[hub] snapshot persisted agent=%s resources=%d ts=%s", agentID, len(frame.Snapshot.Resources), frame.Snapshot.Timestamp)
			}
		case frame.ConfigAck != nil:
			log.Printf("[hub] config ack from %s: update=%s applied=%v version=%d err=%s",
				agentID, frame.ConfigAck.UpdateID, frame.ConfigAck.Applied, frame.ConfigAck.ConfigVersion, frame.ConfigAck.Error)
		case frame.CommandAck != nil:
			log.Printf("[hub] command ack from %s: req=%s success=%v msg=%s", agentID, frame.CommandAck.RequestID, frame.CommandAck.Success, frame.CommandAck.Message)
		}
		cancel()
	}

	if err := scanner.Err(); err != nil && !errors.Is(err, io.EOF) {
		log.Printf("[hub] stream error agent=%s: %v", agentID, err)
	}
	if agentID != "" {
		log.Printf("[hub] connection closed agent=%s", agentID)
	}
}

func (h *Hub) handleRegister(ctx context.Context, agentID string, reg types.AgentRegister) (types.RegisterAck, bool) {
	reg.AgentID = agentID
	clusterNode := reg.Cluster + "/" + reg.NodeName

	blocked, entry, err := h.store.IsBlocked(ctx, agentID, reg.Properties.NodeIP, clusterNode)
	if err != nil {
		log.Printf("[hub] blocklist check error for %s: %v", agentID, err)
		return types.RegisterAck{Accepted: false, Status: types.AdmissionPending, Message: "temporary control-plane error; retry", RetryAfterSeconds: 30}, false
	}
	if blocked {
		_, _, _ = h.store.UpsertRegistration(ctx, reg)
		_, _ = h.store.SetAdmission(ctx, agentID, types.AdmissionBlocked, "blocked: "+entry.Reason, "system")
		return types.RegisterAck{Accepted: false, Status: types.AdmissionBlocked, Message: fmt.Sprintf("agent is blocked: %s", entry.Reason), RetryAfterSeconds: 0}, false
	}

	rec, cfg, err := h.store.UpsertRegistration(ctx, reg)
	if err != nil {
		log.Printf("[hub] registration upsert error for %s: %v", agentID, err)
		return types.RegisterAck{Accepted: false, Status: types.AdmissionPending, Message: "temporary control-plane error; retry", RetryAfterSeconds: 30}, false
	}

	switch rec.AdmissionStatus {
	case types.AdmissionAccepted:
		cfgCopy := cfg
		return types.RegisterAck{Accepted: true, Status: types.AdmissionAccepted, Message: "agent admitted", EffectiveFeatures: &cfgCopy}, true
	case types.AdmissionPending:
		return types.RegisterAck{Accepted: false, Status: types.AdmissionPending, Message: "agent registration pending operator review", RetryAfterSeconds: 30}, false
	case types.AdmissionRejected:
		return types.RegisterAck{Accepted: false, Status: types.AdmissionRejected, Message: "admission_rejected: " + rec.StatusReason, RetryAfterSeconds: defaultRetryAfterSeconds}, false
	case types.AdmissionBlocked:
		return types.RegisterAck{Accepted: false, Status: types.AdmissionBlocked, Message: "agent is blocked: " + rec.StatusReason, RetryAfterSeconds: 0}, false
	default:
		return types.RegisterAck{Accepted: false, Status: types.AdmissionPending, Message: "pending review", RetryAfterSeconds: 30}, false
	}
}

func sendDirect(conn net.Conn, frame types.ServerFrame) error {
	_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	return json.NewEncoder(conn).Encode(frame)
}

func (h *Hub) PushConfigUpdate(agentID string, cfg types.FeatureGatewayConfig, actor, reason string) error {
	sess, ok := h.GetSession(agentID)
	if !ok {
		return fmt.Errorf("agent %s is not online on this control-plane instance", agentID)
	}
	return sess.Send(types.ServerFrame{
		RequestID: fmt.Sprintf("cfg-%d", time.Now().UnixNano()),
		ConfigUpdate: &types.ConfigUpdateCommand{
			UpdateID: fmt.Sprintf("upd-%d", cfg.ConfigVersion), Features: cfg, AppliedBy: actor, Reason: reason,
		},
	})
}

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
