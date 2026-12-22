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
<style>
:root{
  --bg:#f6f8fc; --bg2:#eef3fb; --card:#ffffff; --card2:#fbfdff;
  --border:#dbe5f2; --text:#334155; --muted:#6b7c93; --heading:#1f3b5c;
  --primary:#7ba7d7; --primary-hover:#6a97c9; --warn:#e8c98f; --danger:#e7a9a9;
  --ok:#9cc9b2; --pill:#eaf1f9;
}
*{box-sizing:border-box}
body{font-family:"Segoe UI",Arial,sans-serif;margin:0;background:linear-gradient(180deg,var(--bg),var(--bg2));color:var(--text)}
.wrap{max-width:1280px;margin:0 auto;padding:24px}
.header{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;margin-bottom:18px}
h1{margin:0;font-size:28px;color:var(--heading);font-weight:700;letter-spacing:0.2px}
.subtitle{margin:6px 0 0;color:var(--muted);font-size:13px}
.badge{background:#e8f2fb;color:#56789a;border:1px solid #d5e6f7;padding:6px 10px;border-radius:999px;font-size:12px}
.card{background:var(--card);border:1px solid var(--border);border-radius:14px;padding:16px 18px;margin-bottom:14px;box-shadow:0 4px 14px rgba(72,97,130,0.05)}
.card h3{margin:0 0 12px;color:var(--heading);font-size:15px}
.toolbar{display:flex;align-items:center;gap:10px;margin-bottom:12px;flex-wrap:wrap}
table{width:100%;border-collapse:separate;border-spacing:0}
th,td{padding:11px 10px;border-bottom:1px solid #e6edf6;text-align:left;font-size:13px;vertical-align:middle}
th{color:#5f728a;font-weight:600;background:#f7faff}
tr:hover td{background:#fbfdff}
.muted{color:var(--muted);font-size:12px}
button{background:var(--primary);color:#fff;border:none;padding:8px 12px;border-radius:8px;cursor:pointer;margin-right:4px;font-size:12px;font-weight:600}
button:hover{background:var(--primary-hover)}
button.warn{background:#f2deb3;color:#6f5a2e}
button.warn:hover{background:#ecd39c}
button.danger{background:#f1caca;color:#7a3f3f}
button.danger:hover{background:#eabcbc}
button.ghost{background:#eef4fb;color:#55708d;border:1px solid #dbe7f5}
input{background:#fcfeff;color:var(--text);border:1px solid #ccd9ea;border-radius:8px;padding:9px 10px;font-size:13px;outline:none}
input:focus{border-color:#a9c5e4;box-shadow:0 0 0 3px rgba(123,167,215,0.12)}
.pill{display:inline-block;padding:4px 10px;border-radius:999px;font-size:11px;font-weight:700;background:var(--pill);color:#60758f;border:1px solid #dbe7f5}
.PENDING{background:#fbf3df;color:#8a6a2f;border-color:#f1e2b8}
.ACCEPTED{background:#e8f6ef;color:#4f7f67;border-color:#cfe8d9}
.REJECTED{background:#f9ecec;color:#8a5656;border-color:#efd3d3}
.BLOCKED{background:#f6e7e7;color:#7a4444;border-color:#ebcaca}
.online{color:#5f8f77;font-weight:600}.offline{color:#8a97a8}
#msg{color:#6481a1;font-size:12px;margin-left:6px}
.footer{color:#7b8da3;font-size:12px;margin-top:8px}
</style></head>
<body>
<div class="wrap">
  <div class="header">
    <div>
      <h1>Albatross Control Plane</h1>
      <p class="subtitle">Agent fleet management console</p>
    </div>
    <div class="badge" id="clock">--:--:--</div>
  </div>

  <div class="card">
    <div class="toolbar">
      <button onclick="load()">Refresh</button>
      <span id="msg"></span>
    </div>
    <table>
      <thead><tr><th>Status</th><th>Agent</th><th>Cluster / Node</th><th>Version / OS</th><th>Last Heartbeat</th><th>Actions</th></tr></thead>
      <tbody id="rows"><tr><td colspan="6" class="muted">Loading...</td></tr></tbody>
    </table>
  </div>

  <div class="card">
    <h3>Admission Control</h3>
    <div class="toolbar" style="margin-bottom:0">
      <input id="aid" placeholder="agent_id" style="width:300px"/>
      <input id="reason" placeholder="reason" style="width:320px"/>
      <button onclick="admit('ACCEPTED')">Accept</button>
      <button class="warn" onclick="admit('REJECTED')">Reject (300s)</button>
      <button class="danger" onclick="admit('BLOCKED')">Block</button>
    </div>
    <div class="footer">Accept admits the agent and pushes feature config. Reject enforces a 5-minute reconnect backoff. Block adds to blocklist.</div>
  </div>
</div>
<script>
async function load(){
  const r=await fetch('/api/v1/agents'); const d=await r.json();
  const rows=(d.agents||[]).map(a=>{
    const st=(a.admission_status||'').replace('ADMISSION_STATUS_','');
    const online=a.online?'<span class="online">ONLINE</span>':'<span class="offline">OFFLINE</span>';
    return '<tr>'+
      '<td><span class="pill '+st+'">'+st+'</span> <span class="muted" style="margin-left:6px">'+online+'</span></td>'+
      '<td><b style="color:#2a4668">'+a.agent_id+'</b><div class="muted">'+(a.status_reason||'')+'</div></td>'+
      '<td>'+a.cluster+'<div class="muted">'+a.node_name+'</div></td>'+
      '<td>'+a.agent_version+'<div class="muted">'+(a.os||'')+'/'+(a.arch||'')+'</div></td>'+
      '<td>'+(a.last_heartbeat_at?new Date(a.last_heartbeat_at).toLocaleString():'-')+'</td>'+
      '<td><button class="ghost" onclick="sel(\''+a.agent_id+'\')">Select</button><button onclick="act(\''+a.agent_id+'\',\'ACCEPTED\')">Accept</button><button class="warn" onclick="act(\''+a.agent_id+'\',\'REJECTED\')">Reject</button></td>'+
    '</tr>';
  }).join('');
  document.getElementById('rows').innerHTML=rows||'<tr><td colspan="6" class="muted">No agents registered.</td></tr>';
}
function sel(id){document.getElementById('aid').value=id;}
async function act(id,status){document.getElementById('aid').value=id;await admit(status);}
async function admit(status){
  const id=document.getElementById('aid').value.trim();
  const reason=document.getElementById('reason').value.trim()||'operator action';
  if(!id){document.getElementById('msg').textContent='Enter agent_id';return;}
  const r=await fetch('/api/v1/agents/'+encodeURIComponent(id)+'/admission',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({status,reason,actor:'console'})});
  document.getElementById('msg').textContent=(r.ok?'Saved: ':'Error: ')+status+' '+id;
  load();
}
function tick(){ document.getElementById('clock').textContent = new Date().toLocaleString(); }
tick(); setInterval(tick,1000);
load(); setInterval(load,4000);
</script></body></html>`