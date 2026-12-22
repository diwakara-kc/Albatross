package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/albatross/control-plane/internal/store"
	"github.com/albatross/control-plane/internal/types"
)

type APIServer struct {
	store *store.PostgresStore
	hub   *Hub
	mux   *http.ServeMux
}

func NewAPIServer(st *store.PostgresStore, hub *Hub) *APIServer {
	s := &APIServer{store: st, hub: hub, mux: http.NewServeMux()}
	s.routes()
	return s
}

func (s *APIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *APIServer) routes() {
	s.mux.HandleFunc("/", s.handleIndex)
	s.mux.HandleFunc("/healthz", s.handleHealthz)
	s.mux.HandleFunc("/readyz", s.handleReadyz)
	s.mux.HandleFunc("/api/v1/agents", s.handleAgents)
	s.mux.HandleFunc("/api/v1/agents/", s.handleAgentByID)
	s.mux.HandleFunc("/api/v1/agent-blocklist", s.handleBlocklist)
	s.mux.HandleFunc("/api/v1/agent-blocklist/", s.handleBlocklistByID)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func readJSON(r *http.Request, v any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

func (s *APIServer) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *APIServer) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *APIServer) handleAgents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	agents, err := s.store.ListAgents(r.Context())
	if err != nil {
		log.Printf("[api] list agents: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list agents"})
		return
	}
	for i := range agents {
		agents[i].Online = s.hub.IsOnline(agents[i].AgentID)
	}
	writeJSON(w, http.StatusOK, map[string]any{"count": len(agents), "agents": agents})
}

func (s *APIServer) handleAgentByID(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/agents/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing agent_id"})
		return
	}
	agentID := parts[0]

	if len(parts) == 1 {
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		rec, ok, err := s.store.GetAgent(r.Context(), agentID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to get agent"})
			return
		}
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "agent not found"})
			return
		}
		rec.Online = s.hub.IsOnline(agentID)
		writeJSON(w, http.StatusOK, rec)
		return
	}

	switch parts[1] {
	case "admission":
		s.handleAdmission(w, r, agentID)
	case "features":
		s.handleFeatures(w, r, agentID)
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown agent action"})
	}
}

type admissionRequest struct {
	Status string `json:"status"`
	Reason string `json:"reason"`
	Actor  string `json:"actor"`
}

func (s *APIServer) handleAdmission(w http.ResponseWriter, r *http.Request, agentID string) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var req admissionRequest
	if err := readJSON(r, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	status := types.AdmissionStatus(strings.ToUpper(strings.TrimSpace(req.Status)))
	switch status {
	case "ACCEPTED", "ADMISSION_STATUS_ACCEPTED":
		status = types.AdmissionAccepted
	case "REJECTED", "ADMISSION_STATUS_REJECTED":
		status = types.AdmissionRejected
	case "BLOCKED", "ADMISSION_STATUS_BLOCKED":
		status = types.AdmissionBlocked
	case "PENDING", "ADMISSION_STATUS_PENDING":
		status = types.AdmissionPending
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "status must be ACCEPTED, REJECTED, BLOCKED, or PENDING"})
		return
	}
	if req.Actor == "" { req.Actor = "operator" }
	if req.Reason == "" { req.Reason = "updated via API" }

	rec, err := s.store.SetAdmission(r.Context(), agentID, status, req.Reason, req.Actor)
	if err != nil {
		if err == store.ErrNotFound {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "agent not found"})
			return
		}
		log.Printf("[api] set admission: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to update admission"})
		return
	}

	switch status {
	case types.AdmissionAccepted:
		if cfg, ok, err := s.store.GetFeatures(r.Context(), agentID); err == nil && ok {
			if sess, online := s.hub.GetSession(agentID); online {
				ack := types.ServerFrame{RegisterAck: &types.RegisterAck{
					Accepted: true, Status: types.AdmissionAccepted,
					Message: "admission approved by " + req.Actor, EffectiveFeatures: &cfg,
				}}
				_ = sess.Send(ack)
				_ = s.hub.PushConfigUpdate(agentID, cfg, req.Actor, "admission accepted")
			}
		}
	case types.AdmissionRejected:
		if sess, online := s.hub.GetSession(agentID); online {
			_ = sess.Send(types.ServerFrame{RegisterAck: &types.RegisterAck{
				Accepted: false, Status: types.AdmissionRejected,
				Message: "admission_rejected: " + req.Reason, RetryAfterSeconds: 300,
			}})
			time.Sleep(50 * time.Millisecond)
			s.hub.DisconnectAgent(agentID, "rejected by operator")
		}
	case types.AdmissionBlocked:
		_, _ = s.store.AddBlocklist(r.Context(), types.BlocklistEntry{
			IdentifierType: "agent_id", IdentifierValue: agentID, Reason: req.Reason, BlockedBy: req.Actor,
		})
		s.hub.DisconnectAgent(agentID, "blocked by operator")
	}

	rec.Online = s.hub.IsOnline(agentID)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "agent": rec})
}

type featuresRequest struct {
	CollectWorkloads          *bool  `json:"collect_workloads"`
	CollectServices           *bool  `json:"collect_services"`
	CollectSecrets            *bool  `json:"collect_secrets"`
	CollectConfigMaps         *bool  `json:"collect_configmaps"`
	CollectNetworkPolicies    *bool  `json:"collect_network_policies"`
	CollectPodMetrics         *bool  `json:"collect_pod_metrics"`
	CollectionIntervalSeconds *int32 `json:"collection_interval_seconds"`
	AllowRolloutExecution     *bool  `json:"allow_rollout_execution"`
	AllowScaleRestart         *bool  `json:"allow_scale_restart"`
	AllowDestructiveActions   *bool  `json:"allow_destructive_actions"`
	EnableLiveDiagnostics     *bool  `json:"enable_live_diagnostics"`
	DiagnosticLogTailLines    *int32 `json:"diagnostic_log_tail_lines"`
	Actor                     string `json:"actor"`
	Reason                    string `json:"reason"`
}

func (s *APIServer) handleFeatures(w http.ResponseWriter, r *http.Request, agentID string) {
	switch r.Method {
	case http.MethodGet:
		cfg, ok, err := s.store.GetFeatures(r.Context(), agentID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to get features"})
			return
		}
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "agent not found"})
			return
		}
		writeJSON(w, http.StatusOK, cfg)
	case http.MethodPut:
		current, ok, err := s.store.GetFeatures(r.Context(), agentID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to get features"})
			return
		}
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "agent not found"})
			return
		}
		var req featuresRequest
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
			return
		}
		if req.CollectWorkloads != nil { current.CollectWorkloads = *req.CollectWorkloads }
		if req.CollectServices != nil { current.CollectServices = *req.CollectServices }
		if req.CollectSecrets != nil { current.CollectSecrets = *req.CollectSecrets }
		if req.CollectConfigMaps != nil { current.CollectConfigMaps = *req.CollectConfigMaps }
		if req.CollectNetworkPolicies != nil { current.CollectNetworkPolicies = *req.CollectNetworkPolicies }
		if req.CollectPodMetrics != nil { current.CollectPodMetrics = *req.CollectPodMetrics }
		if req.CollectionIntervalSeconds != nil { current.CollectionIntervalSeconds = *req.CollectionIntervalSeconds }
		if req.AllowRolloutExecution != nil { current.AllowRolloutExecution = *req.AllowRolloutExecution }
		if req.AllowScaleRestart != nil { current.AllowScaleRestart = *req.AllowScaleRestart }
		if req.AllowDestructiveActions != nil { current.AllowDestructiveActions = *req.AllowDestructiveActions }
		if req.EnableLiveDiagnostics != nil { current.EnableLiveDiagnostics = *req.EnableLiveDiagnostics }
		if req.DiagnosticLogTailLines != nil { current.DiagnosticLogTailLines = *req.DiagnosticLogTailLines }
		if req.Actor == "" { req.Actor = "operator" }
		if req.Reason == "" { req.Reason = "feature flags updated via API" }

		updated, err := s.store.UpdateFeatures(r.Context(), agentID, current, req.Actor)
		if err != nil {
			log.Printf("[api] update features: %v", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to update features"})
			return
		}
		pushErr := ""
		if err := s.hub.PushConfigUpdate(agentID, updated, req.Actor, req.Reason); err != nil {
			pushErr = err.Error()
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "features": updated, "pushed_to_agent": pushErr == "", "push_error": pushErr})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *APIServer) handleBlocklist(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		items, err := s.store.ListBlocklist(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list blocklist"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"count": len(items), "items": items})
	case http.MethodPost:
		var entry types.BlocklistEntry
		if err := readJSON(r, &entry); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
			return
		}
		entry.IdentifierType = strings.TrimSpace(entry.IdentifierType)
		entry.IdentifierValue = strings.TrimSpace(entry.IdentifierValue)
		if entry.IdentifierType == "" || entry.IdentifierValue == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "identifier_type and identifier_value are required"})
			return
		}
		switch entry.IdentifierType {
		case "agent_id", "node_ip", "cluster_node":
		default:
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "identifier_type must be agent_id, node_ip, or cluster_node"})
			return
		}
		if entry.Reason == "" { entry.Reason = "blocked via API" }
		if entry.BlockedBy == "" { entry.BlockedBy = "operator" }
		saved, err := s.store.AddBlocklist(r.Context(), entry)
		if err != nil {
			log.Printf("[api] add blocklist: %v", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to add blocklist entry"})
			return
		}
		if entry.IdentifierType == "agent_id" {
			s.hub.DisconnectAgent(entry.IdentifierValue, "added to blocklist")
		}
		writeJSON(w, http.StatusCreated, saved)
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *APIServer) handleBlocklistByID(w http.ResponseWriter, r *http.Request) {
	idStr := strings.TrimPrefix(r.URL.Path, "/api/v1/agent-blocklist/")
	id, err := strconv.Atoi(strings.Trim(idStr, "/"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid blocklist id"})
		return
	}
	if r.Method != http.MethodDelete {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	if err := s.store.RemoveBlocklist(r.Context(), id); err != nil {
		if err == store.ErrNotFound {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "blocklist entry not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to remove blocklist entry"})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *APIServer) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, indexHTML)
}

func ListenAndServeHTTP(addr string, st *store.PostgresStore, hub *Hub) error {
	srv := &http.Server{Addr: addr, Handler: NewAPIServer(st, hub), ReadHeaderTimeout: 5 * time.Second}
	log.Printf("[api] REST/Console listening on %s", addr)
	return srv.ListenAndServe()
}

// Minimal embedded console for ops. Kept compact; production can use the full web UI.
const indexHTML = `<!doctype html>
<html><head><meta charset="utf-8"/><meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Albatross Control Plane</title>
<style>body{font-family:Segoe UI,Arial,sans-serif;margin:20px;background:#0f172a;color:#e2e8f0}a{color:#93c5fd}
.card{background:#1e293b;border:1px solid #334155;border-radius:10px;padding:16px;margin-bottom:12px}
table{width:100%;border-collapse:collapse}th,td{padding:8px;border-bottom:1px solid #334155;text-align:left;font-size:13px}
button{background:#2563eb;color:#fff;border:none;padding:6px 10px;border-radius:6px;cursor:pointer;margin-right:4px}
button.warn{background:#d97706}button.danger{background:#dc2626}.pill{padding:2px 8px;border-radius:999px;font-size:11px;font-weight:700;background:#334155}
.PENDING{background:#78350f}.ACCEPTED{background:#14532d}.REJECTED{background:#7f1d1d}.BLOCKED{background:#450a0a}
input{background:#0f172a;color:#e2e8f0;border:1px solid #475569;border-radius:6px;padding:7px 8px}pre{white-space:pre-wrap}</style></head>
<body>
<h2>Albatross Control Plane (Production)</h2>
<p>PostgreSQL-backed control plane. Use API or this console for admission and feature management.</p>
<div class="card"><button onclick="load()">Refresh</button> <span id="msg"></span>
<table><thead><tr><th>Status</th><th>Agent</th><th>Cluster/Node</th><th>Version/OS</th><th>Last Heartbeat</th><th>Actions</th></tr></thead>
<tbody id="rows"><tr><td colspan="6">Loading...</td></tr></tbody></table></div>
<div class="card"><h3>Admission</h3>
<input id="aid" placeholder="agent_id" style="width:280px"/> <input id="reason" placeholder="reason" style="width:260px"/>
<button onclick="admit('ACCEPTED')">Accept</button><button class="warn" onclick="admit('REJECTED')">Reject (300s)</button><button class="danger" onclick="admit('BLOCKED')">Block</button></div>
<script>
async function load(){const r=await fetch('/api/v1/agents');const d=await r.json();const rows=(d.agents||[]).map(a=>{const st=(a.admission_status||'').replace('ADMISSION_STATUS_','');
return '<tr><td><span class="pill '+st+'">'+st+'</span> '+(a.online?'ONLINE':'OFFLINE')+'</td><td><b>'+a.agent_id+'</b><div style="color:#94a3b8;font-size:12px">'+(a.status_reason||'')+'</div></td>'+
'<td>'+a.cluster+'<div style="color:#94a3b8;font-size:12px">'+a.node_name+'</div></td><td>'+a.agent_version+'<div style="color:#94a3b8;font-size:12px">'+a.os+'/'+a.arch+'</div></td>'+
'<td>'+(a.last_heartbeat_at?new Date(a.last_heartbeat_at).toLocaleString():'-')+'</td>'+
'<td><button onclick="sel(\''+a.agent_id+'\')">Select</button><button onclick="act(\''+a.agent_id+'\',\'ACCEPTED\')">Accept</button><button class="warn" onclick="act(\''+a.agent_id+'\',\'REJECTED\')">Reject</button></td></tr>';}).join('');
document.getElementById('rows').innerHTML=rows||'<tr><td colspan="6">No agents registered.</td></tr>';}
function sel(id){document.getElementById('aid').value=id;}
async function act(id,status){document.getElementById('aid').value=id;await admit(status);}
async function admit(status){const id=document.getElementById('aid').value.trim();const reason=document.getElementById('reason').value.trim()||'operator action';
const r=await fetch('/api/v1/agents/'+encodeURIComponent(id)+'/admission',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({status,reason,actor:'console'})});
document.getElementById('msg').textContent=(r.ok?'OK ':'ERR ')+status+' '+id; load();}
load(); setInterval(load,4000);
</script></body></html>`
