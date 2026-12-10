package store

import (
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/albatross/albatross/internal/types"
)

var (
	ErrNotFound   = errors.New("not found")
	ErrBlocked    = errors.New("agent is blocked")
	ErrNotAllowed = errors.New("operation not allowed")
)

// Store is an in-memory persistence layer mirroring the PostgreSQL model.
// It is safe for concurrent use and keeps the demo self-contained.
type Store struct {
	mu        sync.RWMutex
	agents    map[string]*types.AgentRecord
	features  map[string]types.FeatureGatewayConfig
	blocklist map[int]types.BlocklistEntry
	nextBlockID int
}

func New() *Store {
	return &Store{
		agents:    make(map[string]*types.AgentRecord),
		features:  make(map[string]types.FeatureGatewayConfig),
		blocklist: make(map[int]types.BlocklistEntry),
		nextBlockID: 1,
	}
}

func (s *Store) IsBlocked(agentID, nodeIP, clusterNode string) (bool, types.BlocklistEntry) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, b := range s.blocklist {
		switch b.IdentifierType {
		case "agent_id":
			if b.IdentifierValue == agentID {
				return true, b
			}
		case "node_ip":
			if nodeIP != "" && b.IdentifierValue == nodeIP {
				return true, b
			}
		case "cluster_node":
			if clusterNode != "" && b.IdentifierValue == clusterNode {
				return true, b
			}
		}
	}
	return false, types.BlocklistEntry{}
}

func (s *Store) UpsertRegistration(reg types.AgentRegister) (*types.AgentRecord, types.FeatureGatewayConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC().Format(time.RFC3339)
	rec, exists := s.agents[reg.AgentID]
	if !exists {
		cfg := types.DefaultFeatureConfig()
		// honor local feature hints only as informational; control plane owns effective config
		_ = reg.LocalFeatures
		rec = &types.AgentRecord{
			AgentID:          reg.AgentID,
			Cluster:          reg.Cluster,
			Namespace:        reg.Namespace,
			NodeName:         reg.NodeName,
			TargetType:       "k8s",
			AgentVersion:     reg.Version,
			OS:               reg.Properties.OS,
			Arch:             reg.Properties.Arch,
			NodeIP:           reg.Properties.NodeIP,
			Capabilities:     append([]string{}, reg.Capabilities...),
			Properties:       reg.Properties,
			AdmissionStatus:  types.AdmissionPending,
			StatusReason:     "awaiting operator review",
			LastRegisteredAt: now,
			FeatureConfig:    cfg,
		}
		s.agents[reg.AgentID] = rec
		s.features[reg.AgentID] = cfg
	} else {
		// update observed properties on every registration/heartbeat-reconnect
		rec.Cluster = reg.Cluster
		rec.Namespace = reg.Namespace
		rec.NodeName = reg.NodeName
		rec.AgentVersion = reg.Version
		rec.OS = reg.Properties.OS
		rec.Arch = reg.Properties.Arch
		rec.NodeIP = reg.Properties.NodeIP
		rec.Capabilities = append([]string{}, reg.Capabilities...)
		rec.Properties = reg.Properties
		rec.LastRegisteredAt = now
		// preserve admission status/reason
	}

	cfg := s.features[reg.AgentID]
	rec.FeatureConfig = cfg
	// return copies
	copyRec := *rec
	copyRec.Capabilities = append([]string{}, rec.Capabilities...)
	return &copyRec, cfg, nil
}

func (s *Store) SetOnline(agentID string, online bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.agents[agentID]; ok {
		rec.Online = online
	}
}

func (s *Store) TouchHeartbeat(agentID string, hb types.Heartbeat) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.agents[agentID]
	if !ok {
		return
	}
	rec.LastHeartbeatAt = hb.Timestamp
	rec.Online = true
}

func (s *Store) GetAgent(agentID string) (types.AgentRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.agents[agentID]
	if !ok {
		return types.AgentRecord{}, false
	}
	copyRec := *rec
	copyRec.Capabilities = append([]string{}, rec.Capabilities...)
	copyRec.FeatureConfig = s.features[agentID]
	return copyRec, true
}

func (s *Store) ListAgents() []types.AgentRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]types.AgentRecord, 0, len(s.agents))
	for id, rec := range s.agents {
		c := *rec
		c.Capabilities = append([]string{}, rec.Capabilities...)
		c.FeatureConfig = s.features[id]
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Cluster == out[j].Cluster {
			return out[i].AgentID < out[j].AgentID
		}
		return out[i].Cluster < out[j].Cluster
	})
	return out
}

func (s *Store) SetAdmission(agentID string, status types.AdmissionStatus, reason, actor string) (types.AgentRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.agents[agentID]
	if !ok {
		return types.AgentRecord{}, ErrNotFound
	}
	rec.AdmissionStatus = status
	rec.StatusReason = reason
	if status == types.AdmissionAccepted {
		now := time.Now().UTC().Format(time.RFC3339)
		rec.AdmittedBy = actor
		rec.AdmittedAt = now
	}
	copyRec := *rec
	copyRec.Capabilities = append([]string{}, rec.Capabilities...)
	copyRec.FeatureConfig = s.features[agentID]
	return copyRec, nil
}

func (s *Store) UpdateFeatures(agentID string, patch types.FeatureGatewayConfig, actor string) (types.FeatureGatewayConfig, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.agents[agentID]; !ok {
		return types.FeatureGatewayConfig{}, ErrNotFound
	}
	cfg := s.features[agentID]
	// apply patch as full config but preserve/bump version
	patch.ConfigVersion = cfg.ConfigVersion + 1
	patch.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	// basic sanity
	if patch.CollectionIntervalSeconds <= 0 {
		patch.CollectionIntervalSeconds = 15
	}
	if patch.DiagnosticLogTailLines <= 0 {
		patch.DiagnosticLogTailLines = 100
	}
	s.features[agentID] = patch
	s.agents[agentID].FeatureConfig = patch
	_ = actor
	return patch, nil
}

func (s *Store) GetFeatures(agentID string) (types.FeatureGatewayConfig, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cfg, ok := s.features[agentID]
	return cfg, ok
}

func (s *Store) ListBlocklist() []types.BlocklistEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]types.BlocklistEntry, 0, len(s.blocklist))
	for _, b := range s.blocklist {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *Store) AddBlocklist(entry types.BlocklistEntry) (types.BlocklistEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// dedupe by type+value
	for _, b := range s.blocklist {
		if b.IdentifierType == entry.IdentifierType && b.IdentifierValue == entry.IdentifierValue {
			return b, nil
		}
	}
	entry.ID = s.nextBlockID
	s.nextBlockID++
	entry.CreatedAt = time.Now().UTC().Format(time.RFC3339)
	s.blocklist[entry.ID] = entry

	// if agent_id blocked, mark record
	if entry.IdentifierType == "agent_id" {
		if rec, ok := s.agents[entry.IdentifierValue]; ok {
			rec.AdmissionStatus = types.AdmissionBlocked
			rec.StatusReason = "blocked: " + entry.Reason
			rec.Online = false
		}
	}
	return entry, nil
}

func (s *Store) RemoveBlocklist(id int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.blocklist[id]
	if !ok {
		return ErrNotFound
	}
	delete(s.blocklist, id)
	// if it was an agent_id block, move agent to PENDING so it can be reviewed again
	if b.IdentifierType == "agent_id" {
		if rec, ok := s.agents[b.IdentifierValue]; ok && rec.AdmissionStatus == types.AdmissionBlocked {
			rec.AdmissionStatus = types.AdmissionPending
			rec.StatusReason = "unblocked; awaiting operator review"
		}
	}
	return nil
}
