package types

import "time"

type AdmissionStatus string

const (
	AdmissionUnspecified AdmissionStatus = "ADMISSION_STATUS_UNSPECIFIED"
	AdmissionPending     AdmissionStatus = "ADMISSION_STATUS_PENDING"
	AdmissionAccepted    AdmissionStatus = "ADMISSION_STATUS_ACCEPTED"
	AdmissionRejected    AdmissionStatus = "ADMISSION_STATUS_REJECTED"
	AdmissionBlocked     AdmissionStatus = "ADMISSION_STATUS_BLOCKED"
)

type FeatureGatewayConfig struct {
	CollectWorkloads          bool   `json:"collect_workloads"`
	CollectServices           bool   `json:"collect_services"`
	CollectSecrets            bool   `json:"collect_secrets"`
	CollectConfigMaps         bool   `json:"collect_configmaps"`
	CollectNetworkPolicies    bool   `json:"collect_network_policies"`
	CollectPodMetrics         bool   `json:"collect_pod_metrics"`
	CollectionIntervalSeconds int32  `json:"collection_interval_seconds"`
	AllowRolloutExecution     bool   `json:"allow_rollout_execution"`
	AllowScaleRestart         bool   `json:"allow_scale_restart"`
	AllowDestructiveActions   bool   `json:"allow_destructive_actions"`
	EnableLiveDiagnostics     bool   `json:"enable_live_diagnostics"`
	DiagnosticLogTailLines    int32  `json:"diagnostic_log_tail_lines"`
	ConfigVersion             int64  `json:"config_version"`
	UpdatedAt                 string `json:"updated_at,omitempty"`
}

func DefaultFeatureConfig() FeatureGatewayConfig {
	return FeatureGatewayConfig{
		CollectWorkloads:          true,
		CollectServices:           true,
		CollectSecrets:            false,
		CollectConfigMaps:         true,
		CollectNetworkPolicies:    true,
		CollectPodMetrics:         true,
		CollectionIntervalSeconds: 15,
		AllowRolloutExecution:     false,
		AllowScaleRestart:         false,
		AllowDestructiveActions:   false,
		EnableLiveDiagnostics:     true,
		DiagnosticLogTailLines:    100,
		ConfigVersion:             1,
		UpdatedAt:                 time.Now().UTC().Format(time.RFC3339),
	}
}

type AgentProperties struct {
	Hostname      string `json:"hostname"`
	OS            string `json:"os"`
	Arch          string `json:"arch"`
	KernelVersion string `json:"kernel_version"`
	GoVersion     string `json:"go_version"`
	NodeIP        string `json:"node_ip"`
	PodIP         string `json:"pod_ip"`
	ConfigHash    string `json:"config_hash"`
}

type AgentRegister struct {
	AgentID      string               `json:"agent_id"`
	Cluster      string               `json:"cluster"`
	Namespace    string               `json:"namespace"`
	NodeName     string               `json:"node_name"`
	Version      string               `json:"version"`
	Capabilities []string             `json:"capabilities"`
	Properties   AgentProperties      `json:"properties"`
	LocalFeatures FeatureGatewayConfig `json:"local_features"`
}

type RegisterAck struct {
	Accepted         bool                 `json:"accepted"`
	Status           AdmissionStatus      `json:"status"`
	Message          string               `json:"message"`
	RetryAfterSeconds int32               `json:"retry_after_seconds,omitempty"`
	EffectiveFeatures *FeatureGatewayConfig `json:"effective_features,omitempty"`
}

type ConfigUpdateCommand struct {
	UpdateID string               `json:"update_id"`
	Features FeatureGatewayConfig `json:"features"`
	AppliedBy string              `json:"applied_by"`
	Reason   string               `json:"reason"`
}

type DeployCommand struct {
	DeploymentID string `json:"deployment_id"`
	ManifestYAML string `json:"manifest_yaml"`
	Image        string `json:"image"`
}

type ManageWorkloadCommand struct {
	Action   string `json:"action"` // scale|restart|delete
	Target   string `json:"target"`
	Replicas int32  `json:"replicas,omitempty"`
}

// ServerFrame is sent from control plane to agent.
type ServerFrame struct {
	RequestID    string                `json:"request_id,omitempty"`
	RegisterAck  *RegisterAck          `json:"register_ack,omitempty"`
	Deploy       *DeployCommand        `json:"deploy,omitempty"`
	Manage       *ManageWorkloadCommand `json:"manage,omitempty"`
	ConfigUpdate *ConfigUpdateCommand  `json:"config_update,omitempty"`
	Ping         *Ping                 `json:"ping,omitempty"`
}

type Ping struct {
	Ts string `json:"ts"`
}

// AgentFrame is sent from agent to control plane.
type AgentFrame struct {
	AgentID      string        `json:"agent_id"`
	Register     *AgentRegister `json:"register,omitempty"`
	Heartbeat    *Heartbeat    `json:"heartbeat,omitempty"`
	Snapshot     *Snapshot     `json:"snapshot,omitempty"`
	CommandAck   *CommandAck   `json:"command_ack,omitempty"`
	ConfigAck    *ConfigAck    `json:"config_ack,omitempty"`
}

type Heartbeat struct {
	Timestamp         string  `json:"timestamp"`
	UptimeSeconds     int64   `json:"uptime_seconds"`
	ManagedWorkloads  int     `json:"managed_workloads"`
	MemoryRSSBytes    uint64  `json:"memory_rss_bytes"`
	CPUUtilizationPct float64 `json:"cpu_utilization_pct"`
	RTTLatencyMs      float64 `json:"rtt_latency_ms"`
}

type Snapshot struct {
	Timestamp string                 `json:"timestamp"`
	Resources []ResourceRecord       `json:"resources"`
	Stats     map[string]interface{} `json:"stats,omitempty"`
}

type ResourceRecord struct {
	Kind      string            `json:"kind"`
	Namespace string            `json:"namespace"`
	Name      string            `json:"name"`
	Labels    map[string]string `json:"labels,omitempty"`
	Digest    string            `json:"digest,omitempty"`
	Meta      map[string]any    `json:"meta,omitempty"`
}

type CommandAck struct {
	RequestID string `json:"request_id"`
	Success   bool   `json:"success"`
	Message   string `json:"message"`
}

type ConfigAck struct {
	UpdateID      string `json:"update_id"`
	Applied       bool   `json:"applied"`
	ConfigVersion int64  `json:"config_version"`
	Error         string `json:"error,omitempty"`
}

// REST/API view models

type AgentRecord struct {
	AgentID          string               `json:"agent_id"`
	Cluster          string               `json:"cluster"`
	Namespace        string               `json:"namespace"`
	NodeName         string               `json:"node_name"`
	TargetType       string               `json:"target_type"`
	AgentVersion     string               `json:"agent_version"`
	OS               string               `json:"os"`
	Arch             string               `json:"arch"`
	NodeIP           string               `json:"node_ip"`
	Capabilities     []string             `json:"capabilities"`
	Properties       AgentProperties      `json:"properties"`
	AdmissionStatus  AdmissionStatus      `json:"admission_status"`
	StatusReason     string               `json:"status_reason"`
	AdmittedBy       string               `json:"admitted_by,omitempty"`
	AdmittedAt       string               `json:"admitted_at,omitempty"`
	LastRegisteredAt string               `json:"last_registered_at"`
	LastHeartbeatAt  string               `json:"last_heartbeat_at,omitempty"`
	Online           bool                 `json:"online"`
	FeatureConfig    FeatureGatewayConfig `json:"feature_config"`
}

type BlocklistEntry struct {
	ID              int    `json:"id"`
	IdentifierType  string `json:"identifier_type"` // agent_id, node_ip, cluster_node
	IdentifierValue string `json:"identifier_value"`
	Reason          string `json:"reason"`
	BlockedBy       string `json:"blocked_by"`
	CreatedAt       string `json:"created_at"`
}
