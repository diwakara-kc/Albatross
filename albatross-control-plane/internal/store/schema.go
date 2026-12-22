package store

import (
	"context"
)

func (s *PostgresStore) EnsureSchema(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS agent_registrations (
    agent_id VARCHAR(128) PRIMARY KEY,
    cluster VARCHAR(128) NOT NULL,
    namespace VARCHAR(128) NOT NULL,
    node_name VARCHAR(256) NOT NULL,
    target_type VARCHAR(32) NOT NULL DEFAULT 'k8s',
    agent_version VARCHAR(64) NOT NULL,
    os VARCHAR(32),
    arch VARCHAR(32),
    node_ip VARCHAR(64),
    capabilities JSONB NOT NULL DEFAULT '[]'::jsonb,
    properties JSONB NOT NULL DEFAULT '{}'::jsonb,
    admission_status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    status_reason TEXT,
    admitted_by VARCHAR(128),
    admitted_at TIMESTAMPTZ,
    last_registered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_heartbeat_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
)`,
		`CREATE INDEX IF NOT EXISTS idx_agent_reg_status ON agent_registrations (admission_status)`,
		`CREATE INDEX IF NOT EXISTS idx_agent_reg_cluster ON agent_registrations (cluster)`,
		`CREATE TABLE IF NOT EXISTS agent_feature_configs (
    agent_id VARCHAR(128) PRIMARY KEY REFERENCES agent_registrations(agent_id) ON DELETE CASCADE,
    collect_workloads BOOLEAN NOT NULL DEFAULT true,
    collect_services BOOLEAN NOT NULL DEFAULT true,
    collect_secrets BOOLEAN NOT NULL DEFAULT false,
    collect_configmaps BOOLEAN NOT NULL DEFAULT true,
    collect_network_policies BOOLEAN NOT NULL DEFAULT true,
    collect_pod_metrics BOOLEAN NOT NULL DEFAULT true,
    collection_interval_seconds INT NOT NULL DEFAULT 15,
    allow_rollout_execution BOOLEAN NOT NULL DEFAULT false,
    allow_scale_restart BOOLEAN NOT NULL DEFAULT false,
    allow_destructive_actions BOOLEAN NOT NULL DEFAULT false,
    enable_live_diagnostics BOOLEAN NOT NULL DEFAULT true,
    diagnostic_log_tail_lines INT NOT NULL DEFAULT 100,
    config_version BIGINT NOT NULL DEFAULT 1,
    updated_by VARCHAR(128) NOT NULL DEFAULT 'system',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
)`,
		`CREATE TABLE IF NOT EXISTS agent_blocklist (
    id SERIAL PRIMARY KEY,
    identifier_type VARCHAR(32) NOT NULL,
    identifier_value VARCHAR(256) NOT NULL UNIQUE,
    reason TEXT NOT NULL,
    blocked_by VARCHAR(128) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
)`,
		`CREATE INDEX IF NOT EXISTS idx_blocklist_lookup ON agent_blocklist (identifier_type, identifier_value)`,
		`CREATE TABLE IF NOT EXISTS agent_snapshots (
    id BIGSERIAL PRIMARY KEY,
    agent_id VARCHAR(128) NOT NULL REFERENCES agent_registrations(agent_id) ON DELETE CASCADE,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    snapshot_ts TIMESTAMPTZ,
    resource_count INT NOT NULL DEFAULT 0,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb
)`,
		`CREATE INDEX IF NOT EXISTS idx_agent_snapshots_agent_time ON agent_snapshots (agent_id, received_at DESC)`,
	}
	for _, stmt := range stmts {
		if _, err := s.pool.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}
