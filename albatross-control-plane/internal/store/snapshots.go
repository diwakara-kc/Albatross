package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/albatross/control-plane/internal/types"
)

func (s *PostgresStore) SaveSnapshot(ctx context.Context, agentID string, snap types.Snapshot) error {
	ts, err := time.Parse(time.RFC3339, snap.Timestamp)
	if err != nil {
		ts = time.Now().UTC()
	}
	payload, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `
INSERT INTO agent_snapshots (agent_id, received_at, snapshot_ts, resource_count, payload)
VALUES ($1, NOW(), $2, $3, $4::jsonb)`,
		agentID, ts, len(snap.Resources), string(payload),
	)
	return err
}
