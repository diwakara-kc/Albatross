package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/albatross/control-plane/internal/types"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound = errors.New("not found")
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgres(ctx context.Context, databaseURL string) (*PostgresStore, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	cfg.MaxConns = 10
	cfg.MinConns = 1
	cfg.HealthCheckPeriod = 30 * time.Second

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	ctxPing, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := pool.Ping(ctxPing); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &PostgresStore{pool: pool}, nil
}

func (s *PostgresStore) Close() { s.pool.Close() }

func (s *PostgresStore) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return s.pool.Ping(ctx)
}

func (s *PostgresStore) IsBlocked(ctx context.Context, agentID, nodeIP, clusterNode string) (bool, types.BlocklistEntry, error) {
	const q = `
SELECT id, identifier_type, identifier_value, reason, blocked_by, created_at
FROM agent_blocklist
WHERE (identifier_type = 'agent_id' AND identifier_value = $1)
   OR (identifier_type = 'node_ip' AND identifier_value = $2 AND $2 <> '')
   OR (identifier_type = 'cluster_node' AND identifier_value = $3 AND $3 <> '')
ORDER BY id DESC
LIMIT 1`
	var b types.BlocklistEntry
	var createdAt time.Time
	err := s.pool.QueryRow(ctx, q, agentID, nodeIP, clusterNode).Scan(
		&b.ID, &b.IdentifierType, &b.IdentifierValue, &b.Reason, &b.BlockedBy, &createdAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, types.BlocklistEntry{}, nil
	}
	if err != nil {
		return false, types.BlocklistEntry{}, err
	}
	b.CreatedAt = createdAt.UTC().Format(time.RFC3339)
	return true, b, nil
}

func (s *PostgresStore) UpsertRegistration(ctx context.Context, reg types.AgentRegister) (*types.AgentRecord, types.FeatureGatewayConfig, error) {
	now := time.Now().UTC()
	caps, _ := json.Marshal(reg.Capabilities)
	props, _ := json.Marshal(reg.Properties)
	defaultCfg := types.DefaultFeatureConfig()
	cfgJSON, _ := json.Marshal(defaultCfg)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, types.FeatureGatewayConfig{}, err
	}
	defer tx.Rollback(ctx)

	// ensure feature config row exists (defaults) for new agent
	const upsertAgent = `
INSERT INTO agent_registrations (
	agent_id, cluster, namespace, node_name, target_type, agent_version, os, arch, node_ip,
	capabilities, properties, admission_status, status_reason, last_registered_at, created_at, updated_at
) VALUES ($1,$2,$3,$4,'k8s',$5,$6,$7,$8,$9::jsonb,$10::jsonb,'PENDING','awaiting operator review',$11,$11,$11)
ON CONFLICT (agent_id) DO UPDATE SET
	cluster=EXCLUDED.cluster,
	namespace=EXCLUDED.namespace,
	node_name=EXCLUDED.node_name,
	agent_version=EXCLUDED.agent_version,
	os=EXCLUDED.os,
	arch=EXCLUDED.arch,
	node_ip=EXCLUDED.node_ip,
	capabilities=EXCLUDED.capabilities,
	properties=EXCLUDED.properties,
	last_registered_at=EXCLUDED.last_registered_at,
	updated_at=EXCLUDED.updated_at
RETURNING agent_id, cluster, namespace, node_name, target_type, agent_version, os, arch, node_ip,
	capabilities, properties, admission_status, COALESCE(status_reason,''), COALESCE(admitted_by,''), admitted_at,
	last_registered_at, last_heartbeat_at, created_at, updated_at`

	var rec types.AgentRecord
	var capsRaw, propsRaw []byte
	var admittedAt, lastReg, lastHB, createdAt, updatedAt *time.Time
	var status string
	err = tx.QueryRow(ctx, upsertAgent,
		reg.AgentID, reg.Cluster, reg.Namespace, reg.NodeName, reg.Version,
		reg.Properties.OS, reg.Properties.Arch, reg.Properties.NodeIP,
		string(caps), string(props), now,
	).Scan(
		&rec.AgentID, &rec.Cluster, &rec.Namespace, &rec.NodeName, &rec.TargetType, &rec.AgentVersion,
		&rec.OS, &rec.Arch, &rec.NodeIP, &capsRaw, &propsRaw, &status, &rec.StatusReason, &rec.AdmittedBy,
		&admittedAt, &lastReg, &lastHB, &createdAt, &updatedAt,
	)
	if err != nil {
		return nil, types.FeatureGatewayConfig{}, fmt.Errorf("upsert registration: %w", err)
	}
	_ = json.Unmarshal(capsRaw, &rec.Capabilities)
	_ = json.Unmarshal(propsRaw, &rec.Properties)
	rec.AdmissionStatus = types.AdmissionStatus(status)
	if admittedAt != nil { rec.AdmittedAt = admittedAt.UTC().Format(time.RFC3339) }
	if lastReg != nil { rec.LastRegisteredAt = lastReg.UTC().Format(time.RFC3339) }
	if lastHB != nil { rec.LastHeartbeatAt = lastHB.UTC().Format(time.RFC3339) }

	const upsertCfg = `
INSERT INTO agent_feature_configs (agent_id, collect_workloads, collect_services, collect_secrets, collect_configmaps,
	collect_network_policies, collect_pod_metrics, collection_interval_seconds, allow_rollout_execution,
	allow_scale_restart, allow_destructive_actions, enable_live_diagnostics, diagnostic_log_tail_lines,
	config_version, updated_by, updated_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,'system',$15)
ON CONFLICT (agent_id) DO NOTHING`
	_, err = tx.Exec(ctx, upsertCfg,
		reg.AgentID,
		defaultCfg.CollectWorkloads, defaultCfg.CollectServices, defaultCfg.CollectSecrets, defaultCfg.CollectConfigMaps,
		defaultCfg.CollectNetworkPolicies, defaultCfg.CollectPodMetrics, defaultCfg.CollectionIntervalSeconds,
		defaultCfg.AllowRolloutExecution, defaultCfg.AllowScaleRestart, defaultCfg.AllowDestructiveActions,
		defaultCfg.EnableLiveDiagnostics, defaultCfg.DiagnosticLogTailLines, defaultCfg.ConfigVersion, now,
	)
	if err != nil {
		return nil, types.FeatureGatewayConfig{}, fmt.Errorf("ensure feature config: %w", err)
	}
	_ = cfgJSON

	cfg, err := getFeaturesTx(ctx, tx, reg.AgentID)
	if err != nil {
		return nil, types.FeatureGatewayConfig{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, types.FeatureGatewayConfig{}, err
	}
	rec.FeatureConfig = cfg
	return &rec, cfg, nil
}

func getFeaturesTx(ctx context.Context, tx pgx.Tx, agentID string) (types.FeatureGatewayConfig, error) {
	const q = `
SELECT collect_workloads, collect_services, collect_secrets, collect_configmaps, collect_network_policies,
	collect_pod_metrics, collection_interval_seconds, allow_rollout_execution, allow_scale_restart,
	allow_destructive_actions, enable_live_diagnostics, diagnostic_log_tail_lines, config_version, updated_at
FROM agent_feature_configs WHERE agent_id=$1`
	var c types.FeatureGatewayConfig
	var updatedAt time.Time
	err := tx.QueryRow(ctx, q, agentID).Scan(
		&c.CollectWorkloads, &c.CollectServices, &c.CollectSecrets, &c.CollectConfigMaps, &c.CollectNetworkPolicies,
		&c.CollectPodMetrics, &c.CollectionIntervalSeconds, &c.AllowRolloutExecution, &c.AllowScaleRestart,
		&c.AllowDestructiveActions, &c.EnableLiveDiagnostics, &c.DiagnosticLogTailLines, &c.ConfigVersion, &updatedAt,
	)
	if err != nil {
		return types.FeatureGatewayConfig{}, err
	}
	c.UpdatedAt = updatedAt.UTC().Format(time.RFC3339)
	return c, nil
}

func (s *PostgresStore) TouchHeartbeat(ctx context.Context, agentID string, hb types.Heartbeat) error {
	ts, err := time.Parse(time.RFC3339, hb.Timestamp)
	if err != nil {
		ts = time.Now().UTC()
	}
	_, err = s.pool.Exec(ctx, `UPDATE agent_registrations SET last_heartbeat_at=$2, updated_at=NOW() WHERE agent_id=$1`, agentID, ts)
	return err
}

func (s *PostgresStore) GetAgent(ctx context.Context, agentID string) (types.AgentRecord, bool, error) {
	const q = `
SELECT agent_id, cluster, namespace, node_name, target_type, agent_version, os, arch, node_ip,
	capabilities, properties, admission_status, COALESCE(status_reason,''), COALESCE(admitted_by,''), admitted_at,
	last_registered_at, last_heartbeat_at
FROM agent_registrations WHERE agent_id=$1`
	var rec types.AgentRecord
	var capsRaw, propsRaw []byte
	var status string
	var admittedAt, lastReg, lastHB *time.Time
	err := s.pool.QueryRow(ctx, q, agentID).Scan(
		&rec.AgentID, &rec.Cluster, &rec.Namespace, &rec.NodeName, &rec.TargetType, &rec.AgentVersion,
		&rec.OS, &rec.Arch, &rec.NodeIP, &capsRaw, &propsRaw, &status, &rec.StatusReason, &rec.AdmittedBy,
		&admittedAt, &lastReg, &lastHB,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return types.AgentRecord{}, false, nil
	}
	if err != nil {
		return types.AgentRecord{}, false, err
	}
	_ = json.Unmarshal(capsRaw, &rec.Capabilities)
	_ = json.Unmarshal(propsRaw, &rec.Properties)
	rec.AdmissionStatus = types.AdmissionStatus(status)
	if admittedAt != nil { rec.AdmittedAt = admittedAt.UTC().Format(time.RFC3339) }
	if lastReg != nil { rec.LastRegisteredAt = lastReg.UTC().Format(time.RFC3339) }
	if lastHB != nil { rec.LastHeartbeatAt = lastHB.UTC().Format(time.RFC3339) }
	cfg, ok, err := s.GetFeatures(ctx, agentID)
	if err != nil {
		return types.AgentRecord{}, false, err
	}
	if ok { rec.FeatureConfig = cfg }
	return rec, true, nil
}

func (s *PostgresStore) ListAgents(ctx context.Context) ([]types.AgentRecord, error) {
	const q = `
SELECT r.agent_id, r.cluster, r.namespace, r.node_name, r.target_type, r.agent_version, r.os, r.arch, r.node_ip,
	r.capabilities, r.properties, r.admission_status, COALESCE(r.status_reason,''), COALESCE(r.admitted_by,''), r.admitted_at,
	r.last_registered_at, r.last_heartbeat_at,
	f.collect_workloads, f.collect_services, f.collect_secrets, f.collect_configmaps, f.collect_network_policies,
	f.collect_pod_metrics, f.collection_interval_seconds, f.allow_rollout_execution, f.allow_scale_restart,
	f.allow_destructive_actions, f.enable_live_diagnostics, f.diagnostic_log_tail_lines, f.config_version, f.updated_at
FROM agent_registrations r
LEFT JOIN agent_feature_configs f ON f.agent_id = r.agent_id
ORDER BY r.cluster, r.agent_id`
	rows, err := s.pool.Query(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []types.AgentRecord
	for rows.Next() {
		var rec types.AgentRecord
		var capsRaw, propsRaw []byte
		var status string
		var admittedAt, lastReg, lastHB, cfgUpdatedAt *time.Time
		var cfg types.FeatureGatewayConfig
		var hasCfg bool
		// nullable cfg columns when left join misses (shouldn't happen)
		var cw, cs, csec, ccm, cnp, cpm, are, asr, ada, eld *bool
		var cis, dltl *int32
		var cv *int64
		err := rows.Scan(
			&rec.AgentID, &rec.Cluster, &rec.Namespace, &rec.NodeName, &rec.TargetType, &rec.AgentVersion,
			&rec.OS, &rec.Arch, &rec.NodeIP, &capsRaw, &propsRaw, &status, &rec.StatusReason, &rec.AdmittedBy,
			&admittedAt, &lastReg, &lastHB,
			&cw, &cs, &csec, &ccm, &cnp, &cpm, &cis, &are, &asr, &ada, &eld, &dltl, &cv, &cfgUpdatedAt,
		)
		if err != nil {
			return nil, err
		}
		_ = json.Unmarshal(capsRaw, &rec.Capabilities)
		_ = json.Unmarshal(propsRaw, &rec.Properties)
		rec.AdmissionStatus = types.AdmissionStatus(status)
		if admittedAt != nil { rec.AdmittedAt = admittedAt.UTC().Format(time.RFC3339) }
		if lastReg != nil { rec.LastRegisteredAt = lastReg.UTC().Format(time.RFC3339) }
		if lastHB != nil { rec.LastHeartbeatAt = lastHB.UTC().Format(time.RFC3339) }
		if cw != nil {
			hasCfg = true
			cfg = types.FeatureGatewayConfig{
				CollectWorkloads: *cw, CollectServices: *cs, CollectSecrets: *csec, CollectConfigMaps: *ccm,
				CollectNetworkPolicies: *cnp, CollectPodMetrics: *cpm, CollectionIntervalSeconds: *cis,
				AllowRolloutExecution: *are, AllowScaleRestart: *asr, AllowDestructiveActions: *ada,
				EnableLiveDiagnostics: *eld, DiagnosticLogTailLines: *dltl, ConfigVersion: *cv,
			}
			if cfgUpdatedAt != nil { cfg.UpdatedAt = cfgUpdatedAt.UTC().Format(time.RFC3339) }
		}
		if hasCfg { rec.FeatureConfig = cfg } else { rec.FeatureConfig = types.DefaultFeatureConfig() }
		out = append(out, rec)
	}
	return out, rows.Err()
}

func (s *PostgresStore) SetAdmission(ctx context.Context, agentID string, status types.AdmissionStatus, reason, actor string) (types.AgentRecord, error) {
	now := time.Now().UTC()
	var err error
	if status == types.AdmissionAccepted {
		_, err = s.pool.Exec(ctx, `
UPDATE agent_registrations
SET admission_status=$2, status_reason=$3, admitted_by=$4, admitted_at=$5, updated_at=$5
WHERE agent_id=$1`, agentID, string(status), reason, actor, now)
	} else {
		_, err = s.pool.Exec(ctx, `
UPDATE agent_registrations
SET admission_status=$2, status_reason=$3, updated_at=$4
WHERE agent_id=$1`, agentID, string(status), reason, now)
	}
	if err != nil {
		return types.AgentRecord{}, err
	}
	rec, ok, err := s.GetAgent(ctx, agentID)
	if err != nil { return types.AgentRecord{}, err }
	if !ok { return types.AgentRecord{}, ErrNotFound }
	return rec, nil
}

func (s *PostgresStore) UpdateFeatures(ctx context.Context, agentID string, patch types.FeatureGatewayConfig, actor string) (types.FeatureGatewayConfig, error) {
	if patch.CollectionIntervalSeconds <= 0 { patch.CollectionIntervalSeconds = 15 }
	if patch.DiagnosticLogTailLines <= 0 { patch.DiagnosticLogTailLines = 100 }
	now := time.Now().UTC()
	const q = `
UPDATE agent_feature_configs SET
	collect_workloads=$2, collect_services=$3, collect_secrets=$4, collect_configmaps=$5,
	collect_network_policies=$6, collect_pod_metrics=$7, collection_interval_seconds=$8,
	allow_rollout_execution=$9, allow_scale_restart=$10, allow_destructive_actions=$11,
	enable_live_diagnostics=$12, diagnostic_log_tail_lines=$13,
	config_version = config_version + 1, updated_by=$14, updated_at=$15
WHERE agent_id=$1
RETURNING collect_workloads, collect_services, collect_secrets, collect_configmaps, collect_network_policies,
	collect_pod_metrics, collection_interval_seconds, allow_rollout_execution, allow_scale_restart,
	allow_destructive_actions, enable_live_diagnostics, diagnostic_log_tail_lines, config_version, updated_at`
	var c types.FeatureGatewayConfig
	var updatedAt time.Time
	err := s.pool.QueryRow(ctx, q,
		agentID,
		patch.CollectWorkloads, patch.CollectServices, patch.CollectSecrets, patch.CollectConfigMaps,
		patch.CollectNetworkPolicies, patch.CollectPodMetrics, patch.CollectionIntervalSeconds,
		patch.AllowRolloutExecution, patch.AllowScaleRestart, patch.AllowDestructiveActions,
		patch.EnableLiveDiagnostics, patch.DiagnosticLogTailLines, actor, now,
	).Scan(
		&c.CollectWorkloads, &c.CollectServices, &c.CollectSecrets, &c.CollectConfigMaps, &c.CollectNetworkPolicies,
		&c.CollectPodMetrics, &c.CollectionIntervalSeconds, &c.AllowRolloutExecution, &c.AllowScaleRestart,
		&c.AllowDestructiveActions, &c.EnableLiveDiagnostics, &c.DiagnosticLogTailLines, &c.ConfigVersion, &updatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return types.FeatureGatewayConfig{}, ErrNotFound
	}
	if err != nil { return types.FeatureGatewayConfig{}, err }
	c.UpdatedAt = updatedAt.UTC().Format(time.RFC3339)
	return c, nil
}

func (s *PostgresStore) GetFeatures(ctx context.Context, agentID string) (types.FeatureGatewayConfig, bool, error) {
	const q = `
SELECT collect_workloads, collect_services, collect_secrets, collect_configmaps, collect_network_policies,
	collect_pod_metrics, collection_interval_seconds, allow_rollout_execution, allow_scale_restart,
	allow_destructive_actions, enable_live_diagnostics, diagnostic_log_tail_lines, config_version, updated_at
FROM agent_feature_configs WHERE agent_id=$1`
	var c types.FeatureGatewayConfig
	var updatedAt time.Time
	err := s.pool.QueryRow(ctx, q, agentID).Scan(
		&c.CollectWorkloads, &c.CollectServices, &c.CollectSecrets, &c.CollectConfigMaps, &c.CollectNetworkPolicies,
		&c.CollectPodMetrics, &c.CollectionIntervalSeconds, &c.AllowRolloutExecution, &c.AllowScaleRestart,
		&c.AllowDestructiveActions, &c.EnableLiveDiagnostics, &c.DiagnosticLogTailLines, &c.ConfigVersion, &updatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return types.FeatureGatewayConfig{}, false, nil
	}
	if err != nil { return types.FeatureGatewayConfig{}, false, err }
	c.UpdatedAt = updatedAt.UTC().Format(time.RFC3339)
	return c, true, nil
}

func (s *PostgresStore) ListBlocklist(ctx context.Context) ([]types.BlocklistEntry, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, identifier_type, identifier_value, reason, blocked_by, created_at FROM agent_blocklist ORDER BY id`)
	if err != nil { return nil, err }
	defer rows.Close()
	var out []types.BlocklistEntry
	for rows.Next() {
		var b types.BlocklistEntry
		var createdAt time.Time
		if err := rows.Scan(&b.ID, &b.IdentifierType, &b.IdentifierValue, &b.Reason, &b.BlockedBy, &createdAt); err != nil {
			return nil, err
		}
		b.CreatedAt = createdAt.UTC().Format(time.RFC3339)
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *PostgresStore) AddBlocklist(ctx context.Context, entry types.BlocklistEntry) (types.BlocklistEntry, error) {
	now := time.Now().UTC()
	const q = `
INSERT INTO agent_blocklist (identifier_type, identifier_value, reason, blocked_by, created_at)
VALUES ($1,$2,$3,$4,$5)
ON CONFLICT (identifier_value) DO UPDATE SET reason=EXCLUDED.reason, blocked_by=EXCLUDED.blocked_by
RETURNING id, identifier_type, identifier_value, reason, blocked_by, created_at`
	var b types.BlocklistEntry
	var createdAt time.Time
	err := s.pool.QueryRow(ctx, q, entry.IdentifierType, entry.IdentifierValue, entry.Reason, entry.BlockedBy, now).Scan(
		&b.ID, &b.IdentifierType, &b.IdentifierValue, &b.Reason, &b.BlockedBy, &createdAt,
	)
	if err != nil { return types.BlocklistEntry{}, err }
	b.CreatedAt = createdAt.UTC().Format(time.RFC3339)

	if entry.IdentifierType == "agent_id" {
		_, _ = s.pool.Exec(ctx, `UPDATE agent_registrations SET admission_status='BLOCKED', status_reason=$2, updated_at=$3 WHERE agent_id=$1`, entry.IdentifierValue, "blocked: "+entry.Reason, now)
	}
	return b, nil
}

func (s *PostgresStore) RemoveBlocklist(ctx context.Context, id int) error {
	var identType, identValue string
	err := s.pool.QueryRow(ctx, `DELETE FROM agent_blocklist WHERE id=$1 RETURNING identifier_type, identifier_value`, id).Scan(&identType, &identValue)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil { return err }
	if identType == "agent_id" {
		_, _ = s.pool.Exec(ctx, `UPDATE agent_registrations SET admission_status='PENDING', status_reason='unblocked; awaiting operator review', updated_at=NOW() WHERE agent_id=$1 AND admission_status='BLOCKED'`, identValue)
	}
	return nil
}
