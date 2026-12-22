package agent

import (
	"context"
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/albatross/agent/internal/types"
)

type Config struct {
	ControlAddr  string
	AgentID      string
	Cluster      string
	Namespace    string
	NodeName     string
	Version      string
	TargetType   string
	Capabilities []string
}

func DefaultConfig() Config {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "unknown-host"
	}
	return Config{
		ControlAddr: env("ALBATROSS_CONTROL_ADDR", "127.0.0.1:9090"),
		AgentID:     env("ALBATROSS_AGENT_ID", "agent-"+sanitize(hostname)),
		Cluster:     env("ALBATROSS_CLUSTER", "prod-eks-01"),
		Namespace:   env("ALBATROSS_NAMESPACE", "albatross-system"),
		NodeName:    env("ALBATROSS_NODE_NAME", hostname),
		Version:     env("ALBATROSS_AGENT_VERSION", "v1.4.2"),
		TargetType:  "k8s",
		Capabilities: []string{
			"k8s-deploy", "k8s-scale", "k8s-rollback", "k8s-logs", "dex-hmac", "netsec-collector",
		},
	}
}

type Runner struct {
	cfg     Config
	started time.Time

	mu       sync.RWMutex
	features types.FeatureGatewayConfig
	admitted bool
	stopCh   chan struct{}

	collector ResourceCollector
}

func NewRunner(cfg Config) *Runner {
	r := &Runner{
		cfg:      cfg,
		started:  time.Now(),
		features: types.DefaultFeatureConfig(),
		stopCh:   make(chan struct{}),
	}
	c, err := NewK8sCollector()
	if err != nil {
		log.Printf("[agent] kubernetes collector unavailable, using simulated collector: %v", err)
		r.collector = &SimulatedCollector{}
	} else {
		log.Printf("[agent] kubernetes collector initialized (real cluster discovery enabled)")
		r.collector = c
	}
	return r
}

func (r *Runner) Run() {
	backoff := 5 * time.Second
	for {
		err := r.runOnce()
		if err != nil {
			log.Printf("[agent] session ended: %v", err)
		}
		// runOnce returns nil when it handled a rejection/backoff itself; otherwise use small reconnect backoff
		if err == nil {
			// already slept per server directive
			backoff = 5 * time.Second
			continue
		}
		jitter := time.Duration(rand.Intn(2000)) * time.Millisecond
		sleep := backoff + jitter
		log.Printf("[agent] reconnecting in %s...", sleep.Round(time.Millisecond))
		time.Sleep(sleep)
		if backoff < 60*time.Second {
			backoff *= 2
			if backoff > 60*time.Second {
				backoff = 60 * time.Second
			}
		}
	}
}

func (r *Runner) runOnce() error {
	log.Printf("[agent] dialing Albatross control plane at %s (agent_id=%s cluster=%s)", r.cfg.ControlAddr, r.cfg.AgentID, r.cfg.Cluster)
	conn, err := net.DialTimeout("tcp", r.cfg.ControlAddr, 10*time.Second)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	enc := json.NewEncoder(conn)
	dec := json.NewDecoder(bufio.NewReaderSize(conn, 1024*1024))

	// 1) Register
	reg := r.buildRegister()
	if err := enc.Encode(types.AgentFrame{AgentID: r.cfg.AgentID, Register: &reg}); err != nil {
		return fmt.Errorf("send register: %w", err)
	}
	log.Printf("[agent] registration sent (version=%s os=%s/%s node=%s)", reg.Version, reg.Properties.OS, reg.Properties.Arch, reg.NodeName)

	// 2) Wait for RegisterAck
	_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	var ackFrame types.ServerFrame
	if err := dec.Decode(&ackFrame); err != nil {
		return fmt.Errorf("read register ack: %w", err)
	}
	_ = conn.SetReadDeadline(time.Time{})
	if ackFrame.RegisterAck == nil {
		return fmt.Errorf("expected register_ack, got different frame")
	}
	ack := ackFrame.RegisterAck
	log.Printf("[agent] register ack: accepted=%v status=%s message=%q retry_after=%ds",
		ack.Accepted, ack.Status, ack.Message, ack.RetryAfterSeconds)

	if !ack.Accepted {
		r.setAdmitted(false)
		return r.handleDenied(ack)
	}

	// Accepted.
	r.setAdmitted(true)
	if ack.EffectiveFeatures != nil {
		r.setFeatures(*ack.EffectiveFeatures)
		log.Printf("[agent] effective feature config applied (version=%d collect_secrets=%v allow_rollouts=%v interval=%ds)",
			ack.EffectiveFeatures.ConfigVersion, ack.EffectiveFeatures.CollectSecrets, ack.EffectiveFeatures.AllowRolloutExecution, ack.EffectiveFeatures.CollectionIntervalSeconds)
	}

	// 3) Start background loops (heartbeat + snapshot collector) and read server frames.
	sessionDone := make(chan struct{})
	var once sync.Once
	closeSession := func() { once.Do(func() { close(sessionDone) }) }

	go r.heartbeatLoop(enc, sessionDone)
	go r.snapshotLoop(enc, sessionDone)

	for {
		var frame types.ServerFrame
		if err := dec.Decode(&frame); err != nil {
			closeSession()
			return fmt.Errorf("read server frame: %w", err)
		}
		r.handleServerFrame(enc, frame)
	}
}

func (r *Runner) handleDenied(ack *types.RegisterAck) error {
	switch ack.Status {
	case types.AdmissionBlocked:
		log.Printf("[agent] BLOCKED by control plane: %s. Agent will stop retrying. Operator must remove blocklist entry.", ack.Message)
		// Permanent stop in this demo process.
		sleepForever()
		return nil
	case types.AdmissionRejected:
		secs := ack.RetryAfterSeconds
		if secs <= 0 {
			secs = 300
		}
		log.Printf("[agent] registration denied by Albatross control plane; entering %ds backoff before retry", secs)
		r.sleepWithTicks(time.Duration(secs) * time.Second)
		return nil
	case types.AdmissionPending:
		secs := ack.RetryAfterSeconds
		if secs <= 0 {
			secs = 30
		}
		log.Printf("[agent] registration pending operator review; retrying in %ds", secs)
		r.sleepWithTicks(time.Duration(secs) * time.Second)
		return nil
	default:
		secs := ack.RetryAfterSeconds
		if secs <= 0 {
			secs = 30
		}
		log.Printf("[agent] not admitted (status=%s); retrying in %ds", ack.Status, secs)
		time.Sleep(time.Duration(secs) * time.Second)
		return nil
	}
}

func (r *Runner) handleServerFrame(enc *json.Encoder, frame types.ServerFrame) {
	if frame.ConfigUpdate != nil {
		r.applyConfigUpdate(enc, *frame.ConfigUpdate)
		return
	}
	if frame.Ping != nil {
		log.Printf("[agent] ping from server ts=%s", frame.Ping.Ts)
		return
	}
	if frame.Deploy != nil {
		r.handleDeploy(enc, frame.RequestID, *frame.Deploy)
		return
	}
	if frame.Manage != nil {
		r.handleManage(enc, frame.RequestID, *frame.Manage)
		return
	}
	if frame.RegisterAck != nil {
		// server can re-ack (e.g. operator accepted while pending in a future enhancement)
		log.Printf("[agent] received register_ack update: accepted=%v status=%s msg=%s", frame.RegisterAck.Accepted, frame.RegisterAck.Status, frame.RegisterAck.Message)
		if frame.RegisterAck.Accepted && frame.RegisterAck.EffectiveFeatures != nil {
			r.setAdmitted(true)
			r.setFeatures(*frame.RegisterAck.EffectiveFeatures)
		}
		if !frame.RegisterAck.Accepted && frame.RegisterAck.Status == types.AdmissionRejected {
			log.Printf("[agent] server revoked admission; will backoff %ds on reconnect", frame.RegisterAck.RetryAfterSeconds)
		}
	}
}

func (r *Runner) applyConfigUpdate(enc *json.Encoder, cmd types.ConfigUpdateCommand) {
	r.setFeatures(cmd.Features)
	log.Printf("[agent] CONFIG UPDATE applied: update_id=%s version=%d by=%s reason=%q", cmd.UpdateID, cmd.Features.ConfigVersion, cmd.AppliedBy, cmd.Reason)
	log.Printf("[agent]   collect_workloads=%v collect_services=%v collect_secrets=%v collect_configmaps=%v collect_netpol=%v collect_metrics=%v",
		cmd.Features.CollectWorkloads, cmd.Features.CollectServices, cmd.Features.CollectSecrets, cmd.Features.CollectConfigMaps, cmd.Features.CollectNetworkPolicies, cmd.Features.CollectPodMetrics)
	log.Printf("[agent]   allow_rollout_execution=%v allow_scale_restart=%v allow_destructive=%v live_diag=%v interval=%ds tail=%d",
		cmd.Features.AllowRolloutExecution, cmd.Features.AllowScaleRestart, cmd.Features.AllowDestructiveActions, cmd.Features.EnableLiveDiagnostics, cmd.Features.CollectionIntervalSeconds, cmd.Features.DiagnosticLogTailLines)

	_ = enc.Encode(types.AgentFrame{
		AgentID: r.cfg.AgentID,
		ConfigAck: &types.ConfigAck{
			UpdateID:      cmd.UpdateID,
			Applied:       true,
			ConfigVersion: cmd.Features.ConfigVersion,
		},
	})
}

func (r *Runner) handleDeploy(enc *json.Encoder, requestID string, cmd types.DeployCommand) {
	f := r.getFeatures()
	if !f.AllowRolloutExecution {
		log.Printf("[agent] DENIED deploy %s: allow_rollout_execution=false (feature gateway)", cmd.DeploymentID)
		_ = enc.Encode(types.AgentFrame{AgentID: r.cfg.AgentID, CommandAck: &types.CommandAck{
			RequestID: requestID, Success: false, Message: "E_FEATURE_DISABLED: rollout execution is disabled by feature gateway",
		}})
		return
	}
	// Simulated execution.
	log.Printf("[agent] executing deploy deployment_id=%s image=%s", cmd.DeploymentID, cmd.Image)
	_ = enc.Encode(types.AgentFrame{AgentID: r.cfg.AgentID, CommandAck: &types.CommandAck{
		RequestID: requestID, Success: true, Message: "deploy applied (simulated)",
	}})
}

func (r *Runner) handleManage(enc *json.Encoder, requestID string, cmd types.ManageWorkloadCommand) {
	f := r.getFeatures()
	allowed := false
	switch cmd.Action {
	case "scale", "restart":
		allowed = f.AllowScaleRestart
	case "delete":
		allowed = f.AllowDestructiveActions
	default:
		allowed = false
	}
	if !allowed {
		log.Printf("[agent] DENIED manage action=%s target=%s by feature gateway", cmd.Action, cmd.Target)
		_ = enc.Encode(types.AgentFrame{AgentID: r.cfg.AgentID, CommandAck: &types.CommandAck{
			RequestID: requestID, Success: false, Message: "E_FEATURE_DISABLED: action not permitted by feature gateway",
		}})
		return
	}
	log.Printf("[agent] executing manage action=%s target=%s replicas=%d", cmd.Action, cmd.Target, cmd.Replicas)
	_ = enc.Encode(types.AgentFrame{AgentID: r.cfg.AgentID, CommandAck: &types.CommandAck{
		RequestID: requestID, Success: true, Message: "manage action applied (simulated)",
	}})
}

func (r *Runner) heartbeatLoop(enc *json.Encoder, done <-chan struct{}) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			hb := types.Heartbeat{
				Timestamp:         time.Now().UTC().Format(time.RFC3339),
				UptimeSeconds:     int64(time.Since(r.started).Seconds()),
				ManagedWorkloads:  48,
				MemoryRSSBytes:    currentRSS(),
				CPUUtilizationPct: 0.85,
				RTTLatencyMs:      1.42,
			}
			if err := enc.Encode(types.AgentFrame{AgentID: r.cfg.AgentID, Heartbeat: &hb}); err != nil {
				log.Printf("[agent] heartbeat send error: %v", err)
				return
			}
		}
	}
}

func (r *Runner) snapshotLoop(enc *json.Encoder, done <-chan struct{}) {
	// dynamic interval: re-evaluate after each tick
	for {
		f := r.getFeatures()
		interval := time.Duration(f.CollectionIntervalSeconds) * time.Second
		if interval <= 0 {
			interval = 15 * time.Second
		}
		select {
		case <-done:
			return
		case <-time.After(interval):
		}

		if !r.isAdmitted() {
			continue
		}
		f = r.getFeatures()
		resources := r.collectResources(f)
		snap := types.Snapshot{
			Timestamp: time.Now().UTC().Format(time.RFC3339),
			Resources: resources,
			Stats: map[string]interface{}{
				"resource_count": len(resources),
				"config_version": f.ConfigVersion,
			},
		}
		if err := enc.Encode(types.AgentFrame{AgentID: r.cfg.AgentID, Snapshot: &snap}); err != nil {
			log.Printf("[agent] snapshot send error: %v", err)
			return
		}
		log.Printf("[agent] snapshot sent: resources=%d (workloads=%v services=%v secrets=%v netpol=%v metrics=%v interval=%ds)",
			len(resources), f.CollectWorkloads, f.CollectServices, f.CollectSecrets, f.CollectNetworkPolicies, f.CollectPodMetrics, f.CollectionIntervalSeconds)
	}
}

func (r *Runner) collectResources(f types.FeatureGatewayConfig) []types.ResourceRecord {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	resources, err := r.collector.Collect(ctx, r.cfg, f)
	if err != nil {
		log.Printf("[agent] collection error: %v", err)
		return nil
	}
	return resources
}

// SimulatedCollector is a safe fallback when Kubernetes API is not available (e.g. local dev without cluster).
type SimulatedCollector struct{}

func (s *SimulatedCollector) Collect(_ context.Context, cfg Config, f types.FeatureGatewayConfig) ([]types.ResourceRecord, error) {
	var out []types.ResourceRecord
	ns := cfg.Namespace

	if f.CollectWorkloads {
		out = append(out,
			types.ResourceRecord{Kind: "Deployment", Namespace: ns, Name: "checkout-api", Labels: map[string]string{"app": "checkout"}, Digest: digest("checkout-api:v1")},
			types.ResourceRecord{Kind: "Deployment", Namespace: ns, Name: "payments-worker", Labels: map[string]string{"app": "payments"}, Digest: digest("payments-worker:v1")},
			types.ResourceRecord{Kind: "StatefulSet", Namespace: ns, Name: "redis", Labels: map[string]string{"app": "redis"}, Digest: digest("redis:7")},
		)
	}
	if f.CollectServices {
		out = append(out,
			types.ResourceRecord{Kind: "Service", Namespace: ns, Name: "checkout-api", Meta: map[string]any{"port": 8080, "type": "ClusterIP"}},
			types.ResourceRecord{Kind: "Ingress", Namespace: ns, Name: "checkout-public", Meta: map[string]any{"host": "checkout.example.com"}},
		)
	}
	if f.CollectConfigMaps {
		out = append(out,
			types.ResourceRecord{Kind: "ConfigMap", Namespace: ns, Name: "checkout-config", Digest: digest("feature_flag=true")},
		)
	}
	if f.CollectSecrets {
		// Feature-gated: only HMAC/digest metadata is emitted, never raw values.
		out = append(out,
			types.ResourceRecord{Kind: "Secret", Namespace: ns, Name: "checkout-db", Digest: "hmac-sha256:" + digest("super-secret-value"), Meta: map[string]any{"keys": []string{"DB_PASSWORD"}, "value_exposed": false}},
		)
	}
	if f.CollectNetworkPolicies {
		out = append(out,
			types.ResourceRecord{Kind: "NetworkPolicy", Namespace: ns, Name: "checkout-deny-all", Meta: map[string]any{"policyTypes": []string{"Ingress", "Egress"}}},
		)
	}
	if f.CollectPodMetrics {
		out = append(out,
			types.ResourceRecord{Kind: "PodMetrics", Namespace: ns, Name: "checkout-api-7d8f9", Meta: map[string]any{"cpu_m": 42, "memory_mib": 128, "phase": "Running"}},
			types.ResourceRecord{Kind: "PodMetrics", Namespace: ns, Name: "payments-worker-5c6b7", Meta: map[string]any{"cpu_m": 18, "memory_mib": 96, "phase": "Running"}},
		)
	}
	return out, nil
}
func (r *Runner) buildRegister() types.AgentRegister {
	host, _ := os.Hostname()
	nodeIP := guessLocalIP()
	cfgHash := digest(fmt.Sprintf("%s|%s|%s", r.cfg.AgentID, r.cfg.Cluster, r.cfg.Version))
	return types.AgentRegister{
		AgentID:      r.cfg.AgentID,
		Cluster:      r.cfg.Cluster,
		Namespace:    r.cfg.Namespace,
		NodeName:     r.cfg.NodeName,
		Version:      r.cfg.Version,
		Capabilities: append([]string{}, r.cfg.Capabilities...),
		Properties: types.AgentProperties{
			Hostname:      host,
			OS:            runtime.GOOS,
			Arch:          runtime.GOARCH,
			KernelVersion: "windows-or-linux-kernel",
			GoVersion:     runtime.Version(),
			NodeIP:        nodeIP,
			PodIP:         nodeIP,
			ConfigHash:    cfgHash,
		},
		LocalFeatures: types.DefaultFeatureConfig(),
	}
}

func (r *Runner) setFeatures(f types.FeatureGatewayConfig) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.features = f
}
func (r *Runner) getFeatures() types.FeatureGatewayConfig {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.features
}
func (r *Runner) setAdmitted(v bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.admitted = v
}
func (r *Runner) isAdmitted() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.admitted
}

func (r *Runner) sleepWithTicks(d time.Duration) {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		remaining := time.Until(deadline).Round(time.Second)
		log.Printf("[agent] backoff remaining: %s", remaining)
		sleep := 30 * time.Second
		if remaining < sleep {
			sleep = remaining
		}
		if sleep > 0 {
			time.Sleep(sleep)
		}
	}
}

func sleepForever() {
	// blocked agents should not retry; in a real daemon this may exit or wait for operator intervention.
	for {
		log.Printf("[agent] blocked; sleeping indefinitely (restart with new identity or ask operator to unblock)")
		time.Sleep(10 * time.Minute)
	}
}

func digest(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:8])
}

func sanitize(s string) string {
	out := make([]rune, 0, len(s))
	for _, ch := range s {
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' {
			out = append(out, ch)
		} else {
			out = append(out, '-')
		}
	}
	return string(out)
}

func guessLocalIP() string {
	conn, err := net.Dial("udp", "8.8.8.8:80")
	if err != nil {
		return "127.0.0.1"
	}
	defer conn.Close()
	local, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok {
		return "127.0.0.1"
	}
	return local.IP.String()
}

func currentRSS() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.Sys
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
