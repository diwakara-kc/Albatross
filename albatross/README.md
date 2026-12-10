# Albatross Agent & Control Plane (Go reference implementation)

This folder contains a runnable, stdlib-only Go implementation of the architecture in `agent-architecture.md`.
It demonstrates the key flows end-to-end:

- Egress-only agent connects outbound to the control plane
- Agent registration + online directory properties
- Admission lifecycle: `PENDING`, `ACCEPTED`, `REJECTED` (300s retry), `BLOCKED`
- Feature Gateway (client-side enforcement + dynamic remote updates)
- REST API + minimal web console for fleet/admission/feature/blocklist management

> Transport note: the normative spec uses gRPC/protobuf. This demo uses a **newline-delimited JSON bidirectional stream over TCP** to keep it runnable with no external dependencies. The message shapes and state machine map 1:1 to the spec.

## Project layout

```
albatross/
  cmd/
    albatrossd/          # Control plane (API + stream hub)
    albatross-agent/     # Agent daemon
  internal/
    types/               # Shared message/domain types
    store/               # In-memory store (mirrors Postgres model)
    server/              # Hub (stream) + REST API + web console
    agent/               # Agent runner, collectors, feature gateway
  go.mod
```

## Prerequisites

- Go 1.22+ installed (`go version`)
- Windows PowerShell / macOS / Linux terminal
- No external Go modules required (stdlib only)

## Step-by-step: run and test

### 1) Open a terminal in the project

```powershell
cd "C:\Users\diwak\Documents\Garuda Agent Development\albatross"
```

### 2) Start the control plane (`albatrossd`)

```powershell
go run .\cmd\albatrossd
```

Expected log:
- AgentControlService listening on `:9090`
- REST/Console listening on `:8090`

Open the console: http://localhost:8090

### 3) Start an agent (new terminal)

```powershell
cd "C:\Users\diwak\Documents\Garuda Agent Development\albatross"
$env:ALBATROSS_AGENT_ID="agent-k8s-prod-01"
$env:ALBATROSS_CLUSTER="prod-eks-01"
$env:ALBATROSS_NODE_NAME="ip-10-0-42-181"
go run .\cmd\albatross-agent
```

Expected behavior:
- Agent dials control plane (egress).
- Control plane registers it as **PENDING**.
- Agent receives `accepted=false, status=PENDING, retry_after=30` and retries (short pending retry for demo).
- In the console, the agent appears in the fleet table as PENDING.

### 4) Accept the agent (UI or API)

**UI:** click **Select** for the agent, then **Accept**.

**API (PowerShell):**
```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8090/api/v1/agents/agent-k8s-prod-01/admission" `
  -ContentType "application/json" `
  -Body '{"status":"ACCEPTED","reason":"Operator verified","actor":"ops-admin"}'
```

Expected:
- Agent log shows `register ack: accepted=true status=ADMISSION_STATUS_ACCEPTED`.
- Agent applies effective feature config.
- Snapshots start streaming (visible in control plane logs as `snapshot from ...`).

### 5) Verify the online directory / agent properties

```powershell
Invoke-RestMethod "http://localhost:8090/api/v1/agents" | ConvertTo-Json -Depth 8
```

You should see: agent_id, cluster, node, version, os/arch, go_version, node_ip, capabilities, admission_status, last_heartbeat.

### 6) Test Feature Gateway (dynamic remote update)

Disable secret collection stays off by default; enable rollout execution live:

```powershell
Invoke-RestMethod -Method Put -Uri "http://localhost:8090/api/v1/agents/agent-k8s-prod-01/features" `
  -ContentType "application/json" `
  -Body '{
    "collect_secrets": true,
    "allow_rollout_execution": true,
    "collection_interval_seconds": 10,
    "actor": "ops-admin",
    "reason": "enable controlled rollout"
  }'
```

Expected:
- Control plane pushes `ConfigUpdateCommand` over the active session.
- Agent logs `CONFIG UPDATE applied...` and sends a config ack.
- Next snapshot includes `Secret` (HMAC digest only, no raw value) and interval changes to 10s.

Turn secrets off again:
```powershell
Invoke-RestMethod -Method Put -Uri "http://localhost:8090/api/v1/agents/agent-k8s-prod-01/features" `
  -ContentType "application/json" -Body '{"collect_secrets": false}'
```

### 7) Test REJECTED state (5-minute retry protocol)

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8090/api/v1/agents/agent-k8s-prod-01/admission" `
  -ContentType "application/json" -Body '{"status":"REJECTED","reason":"Not approved for prod"}'
```

Expected:
- Control plane sends `RegisterAck{accepted:false,status:REJECTED,retry_after_seconds:300}` and closes stream.
- Agent logs: `registration denied by Albatross control plane; entering 300s backoff before retry`.
- Agent sleeps with periodic countdown logs, then retries registration.
- No snapshots/commands while rejected.

To speed up testing, restart the agent (or change code default) after accepting it back.

### 8) Test BLOCKED + blocklist enforcement

```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8090/api/v1/agents/agent-k8s-prod-01/admission" `
  -ContentType "application/json" -Body '{"status":"BLOCKED","reason":"Compromised node"}'
```

Expected:
- Agent is disconnected and marked BLOCKED.
- Blocklist entry created (`agent_id`).
- If agent restarts/reconnects with same agent_id, server responds BLOCKED and agent stops retrying (permanent in demo).

View blocklist:
```powershell
Invoke-RestMethod "http://localhost:8090/api/v1/agent-blocklist" | ConvertTo-Json -Depth 6
```

Unblock (remove blocklist entry, then set pending/accept):
```powershell
Invoke-RestMethod -Method Delete -Uri "http://localhost:8090/api/v1/agent-blocklist/1"
```

### 9) Multiple agents (fleet view)

Start more agents in separate terminals:
```powershell
$env:ALBATROSS_AGENT_ID="agent-k8s-staging-01"; $env:ALBATROSS_CLUSTER="staging-eks-01"; go run .\cmd\albatross-agent
```

## API quick reference

- `GET /api/v1/agents` — list fleet
- `GET /api/v1/agents/{agent_id}` — agent detail
- `POST /api/v1/agents/{agent_id}/admission` — body: `{status, reason, actor}`
- `PUT /api/v1/agents/{agent_id}/features` — feature flag patch
- `GET/POST /api/v1/agent-blocklist`
- `DELETE /api/v1/agent-blocklist/{id}`

## Feature Gateway (enforced at agent)

The agent enforces feature flags locally before collecting/sending data or executing commands:

- `collect_*` flags gate resource collection (secrets only emit HMAC digest, never raw value)
- `allow_rollout_execution` / `allow_scale_restart` / `allow_destructive_actions` gate commands
- `collection_interval_seconds` controls snapshot cadence
- config updates are applied live without restart and acked back to control plane

## Production mapping (per spec)

This demo maps to the real architecture as follows:

| Spec component | Demo implementation |
|---|---|
| gRPC AgentControlService (mTLS) | TCP JSON stream (`internal/server/hub.go`) |
| PostgreSQL tables | In-memory store (`internal/store/store.go`) with same fields |
| Redis pub/sub | Not needed for single-process demo |
| React console | Embedded HTML console (`internal/server/api.go`) |
| K8s API collectors | Simulated resource collector (`internal/agent/runner.go`) |
| mTLS identity binding | agent_id field (mTLS noted in code/docs) |

## Build binaries

```powershell
go build -o bin/albatrossd.exe ./cmd/albatrossd
go build -o bin/albatross-agent.exe ./cmd/albatross-agent
```

## Troubleshooting

- **`go` not recognized**: install Go from https://go.dev/dl/ and reopen terminal.
- **Port in use**: set `ALBATROSS_GRPC_ADDR` / `ALBATROSS_HTTP_ADDR` (server) or `ALBATROSS_CONTROL_ADDR` (agent).
- **Agent keeps retrying**: it is likely `PENDING` (30s retry) or `REJECTED` (300s retry) — accept it in the console.
- **No snapshots**: snapshots stream only when agent is `ACCEPTED`.
