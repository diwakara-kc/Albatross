package server

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/albatross/albatross/internal/store"
	"github.com/albatross/albatross/internal/types"
)

type APIServer struct {
	store *store.Store
	hub   *Hub
	mux   *http.ServeMux
}

func NewAPIServer(st *store.Store, hub *Hub) *APIServer {
	s := &APIServer{store: st, hub: hub, mux: http.NewServeMux()}
	s.routes()
	return s
}

func (s *APIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *APIServer) routes() {
	s.mux.HandleFunc("/", s.handleIndex)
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

func (s *APIServer) handleAgents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count":  len(s.store.ListAgents()),
		"agents": s.store.ListAgents(),
	})
}

func (s *APIServer) handleAgentByID(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/agents/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing agent_id"})
		return
	}
	agentID := parts[0]

	// /api/v1/agents/{agent_id}
	if len(parts) == 1 {
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		rec, ok := s.store.GetAgent(agentID)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "agent not found"})
			return
		}
		_, online := s.hub.GetSession(agentID)
		rec.Online = online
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
	// accept friendly forms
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
	if req.Actor == "" {
		req.Actor = "operator"
	}
	if req.Reason == "" {
		req.Reason = "updated via API"
	}

	rec, err := s.store.SetAdmission(agentID, status, req.Reason, req.Actor)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}

	// Side effects per state machine.
	switch status {
	case types.AdmissionAccepted:
		// If agent is online, push effective config immediately.
		if cfg, ok := s.store.GetFeatures(agentID); ok {
			if sess, online := s.hub.GetSession(agentID); online {
				ack := types.ServerFrame{RegisterAck: &types.RegisterAck{
					Accepted:          true,
					Status:            types.AdmissionAccepted,
					Message:           "admission approved by " + req.Actor,
					EffectiveFeatures: &cfg,
				}}
				_ = sess.Send(ack)
				// also send config update for clarity
				_ = s.hub.PushConfigUpdate(agentID, cfg, req.Actor, "admission accepted")
			}
		}
	case types.AdmissionRejected:
		if sess, online := s.hub.GetSession(agentID); online {
			_ = sess.Send(types.ServerFrame{RegisterAck: &types.RegisterAck{
				Accepted:          false,
				Status:            types.AdmissionRejected,
				Message:           "admission_rejected: " + req.Reason,
				RetryAfterSeconds: 300,
			}})
			// give the frame a moment to flush
			time.Sleep(50 * time.Millisecond)
			s.hub.DisconnectAgent(agentID, "rejected by operator")
		}
	case types.AdmissionBlocked:
		// also add to blocklist for enforcement on reconnect
		_, _ = s.store.AddBlocklist(types.BlocklistEntry{
			IdentifierType:  "agent_id",
			IdentifierValue: agentID,
			Reason:          req.Reason,
			BlockedBy:       req.Actor,
		})
		s.hub.DisconnectAgent(agentID, "blocked by operator")
	}

	_, online := s.hub.GetSession(agentID)
	rec.Online = online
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
		cfg, ok := s.store.GetFeatures(agentID)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "agent not found"})
			return
		}
		writeJSON(w, http.StatusOK, cfg)
	case http.MethodPut:
		current, ok := s.store.GetFeatures(agentID)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "agent not found"})
			return
		}
		var req featuresRequest
		if err := readJSON(r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
			return
		}
		// merge patch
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

		updated, err := s.store.UpdateFeatures(agentID, current, req.Actor)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		pushErr := ""
		if err := s.hub.PushConfigUpdate(agentID, updated, req.Actor, req.Reason); err != nil {
			pushErr = err.Error() // not fatal; config is persisted
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": true,
			"features": updated,
			"pushed_to_agent": pushErr == "",
			"push_error": pushErr,
		})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *APIServer) handleBlocklist(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		items := s.store.ListBlocklist()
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
		saved, err := s.store.AddBlocklist(entry)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		// if agent is currently online and matches, disconnect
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
	if err := s.store.RemoveBlocklist(id); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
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

func ListenAndServeHTTP(addr string, st *store.Store, hub *Hub) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           NewAPIServer(st, hub),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("[api] REST/Console listening on %s", addr)
	return srv.ListenAndServe()
}

const indexHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>Albatross Control Plane - Agent Fleet</title>
<style>
  body{font-family:Segoe UI,Arial,sans-serif;margin:0;background:#0f172a;color:#e2e8f0}
  header{background:#111827;padding:16px 24px;border-bottom:1px solid #334155;display:flex;align-items:center;gap:16px}
  header h1{margin:0;font-size:20px;color:#f8fafc} header span{color:#94a3b8;font-size:13px}
  .wrap{padding:20px 24px;max-width:1400px;margin:0 auto}
  .cards{display:flex;gap:12px;flex-wrap:wrap;margin-bottom:18px}
  .card{background:#1e293b;border:1px solid #334155;border-radius:10px;padding:14px 18px;min-width:140px}
  .card .n{font-size:28px;font-weight:700} .card .l{font-size:12px;color:#94a3b8;margin-top:4px}
  .n.pending{color:#fbbf24}.n.online{color:#4ade80}.n.rejected{color:#fb7185}.n.blocked{color:#f87171}
  .bar{display:flex;gap:10px;align-items:center;margin-bottom:12px;flex-wrap:wrap}
  button{background:#2563eb;color:#fff;border:none;padding:8px 12px;border-radius:6px;cursor:pointer;font-size:13px}
  button:hover{background:#1d4ed8} button.ghost{background:#334155} button.danger{background:#dc2626}
  button.warn{background:#d97706} button.sm{padding:5px 9px;font-size:12px}
  table{width:100%;border-collapse:collapse;background:#1e293b;border:1px solid #334155;border-radius:10px;overflow:hidden}
  th,td{padding:10px 10px;text-align:left;border-bottom:1px solid #334155;font-size:13px;vertical-align:top}
  th{color:#94a3b8;font-weight:600;background:#162032}
  .pill{display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;font-weight:700}
  .PENDING{background:#78350f;color:#fde68a}.ACCEPTED{background:#14532d;color:#bbf7d0}
  .REJECTED{background:#7f1d1d;color:#fecaca}.BLOCKED{background:#450a0a;color:#fca5a5}
  .ONLINE{background:#14532d;color:#86efac}.OFFLINE{background:#334155;color:#cbd5e1}
  .muted{color:#94a3b8} pre{white-space:pre-wrap;word-break:break-word}
  .grid{display:grid;grid-template-columns:2fr 1fr;gap:16px}
  @media(max-width:1000px){.grid{grid-template-columns:1fr}}
  .panel{background:#1e293b;border:1px solid #334155;border-radius:10px;padding:14px}
  .panel h3{margin:0 0 10px 0;font-size:14px;color:#f1f5f9}
  input,select{background:#0f172a;color:#e2e8f0;border:1px solid #475569;border-radius:6px;padding:7px 8px;font-size:13px}
  .row{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:8px}
  label{font-size:12px;color:#cbd5e1}
  #msg{margin-top:10px;font-size:12px;color:#93c5fd;min-height:18px}
  .flags{display:grid;grid-template-columns:1fr 1fr;gap:6px 10px}
  .flags label{display:flex;gap:8px;align-items:center}
  .small{font-size:11px;color:#94a3b8}
</style>
</head>
<body>
<header>
  <h1>Albatross Control Plane</h1>
  <span>Agent Fleet Directory &amp; Feature Gateway (demo)</span>
  <span style="margin-left:auto" id="clock"></span>
</header>
<div class="wrap">
  <div class="cards">
    <div class="card"><div class="n" id="c-total">0</div><div class="l">Total Agents</div></div>
    <div class="card"><div class="n online" id="c-online">0</div><div class="l">Online</div></div>
    <div class="card"><div class="n pending" id="c-pending">0</div><div class="l">Pending Review</div></div>
    <div class="card"><div class="n rejected" id="c-rejected">0</div><div class="l">Rejected/Retrying</div></div>
    <div class="card"><div class="n blocked" id="c-blocked">0</div><div class="l">Blocked</div></div>
  </div>

  <div class="grid">
    <div>
      <div class="bar">
        <strong>Agent Fleet</strong>
        <button class="ghost sm" onclick="loadAgents()">Refresh</button>
        <span class="small">Auto-refreshes every 3s</span>
      </div>
      <div style="overflow:auto">
      <table>
        <thead><tr>
          <th>Status</th><th>Agent ID</th><th>Cluster / Node</th><th>Version / OS</th><th>IP</th><th>Capabilities</th><th>Last Heartbeat</th><th>Actions</th>
        </tr></thead>
        <tbody id="agents-body"><tr><td colspan="8" class="muted">Loading...</td></tr></tbody>
      </table>
      </div>
    </div>

    <div>
      <div class="panel" style="margin-bottom:14px">
        <h3>Admission / Block Action</h3>
        <div class="row"><label>Agent ID</label><input id="adm-agent" style="flex:1" placeholder="agent-k8s-prod-01"/></div>
        <div class="row"><label>Reason</label><input id="adm-reason" style="flex:1" placeholder="Operator verified"/></div>
        <div class="row">
          <button class="sm" onclick="admit('ACCEPTED')">Accept</button>
          <button class="warn sm" onclick="admit('REJECTED')">Reject (5m retry)</button>
          <button class="danger sm" onclick="admit('BLOCKED')">Block</button>
        </div>
        <div id="msg"></div>
      </div>

      <div class="panel" style="margin-bottom:14px">
        <h3>Feature Gateway</h3>
        <div class="row"><label>Agent ID</label><input id="fg-agent" style="flex:1" placeholder="agent-k8s-prod-01"/></div>
        <div class="flags">
          <label><input type="checkbox" id="f_workloads" checked/> collect_workloads</label>
          <label><input type="checkbox" id="f_services" checked/> collect_services</label>
          <label><input type="checkbox" id="f_secrets"/> collect_secrets (HMAC)</label>
          <label><input type="checkbox" id="f_configmaps" checked/> collect_configmaps</label>
          <label><input type="checkbox" id="f_netpol" checked/> collect_netpolicies</label>
          <label><input type="checkbox" id="f_metrics" checked/> collect_pod_metrics</label>
          <label><input type="checkbox" id="f_rollouts"/> allow_rollout_execution</label>
          <label><input type="checkbox" id="f_scale"/> allow_scale_restart</label>
          <label><input type="checkbox" id="f_destructive"/> allow_destructive_actions</label>
          <label><input type="checkbox" id="f_diag" checked/> enable_live_diagnostics</label>
        </div>
        <div class="row" style="margin-top:8px">
          <label>interval(s)</label><input id="f_interval" type="number" value="15" style="width:70px"/>
          <label>log tail</label><input id="f_tail" type="number" value="100" style="width:70px"/>
        </div>
        <div class="row">
          <button class="sm" onclick="loadFeatures()">Load</button>
          <button class="sm" onclick="saveFeatures()">Save &amp; Push</button>
        </div>
      </div>

      <div class="panel">
        <h3>Blocklist</h3>
        <div class="row">
          <select id="bl-type"><option value="agent_id">agent_id</option><option value="node_ip">node_ip</option><option value="cluster_node">cluster_node</option></select>
          <input id="bl-value" placeholder="value" style="flex:1"/>
        </div>
        <div class="row"><input id="bl-reason" placeholder="reason" style="flex:1"/><button class="danger sm" onclick="addBlock()">Block</button></div>
        <div id="blocklist" class="small muted" style="margin-top:8px">No entries</div>
      </div>
    </div>
  </div>
</div>
<script>
const $ = id => document.getElementById(id);
function fmtTs(v){ if(!v) return '<span class="muted">-</span>'; try{ return new Date(v).toLocaleString(); }catch(e){ return v; } }
function pill(cls, text){ return '<span class="pill '+cls+'">'+text+'</span>'; }
function esc(s){ return (s||'').replace(/[&<>"']/g, c=>({ '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;' }[c])); }

async function loadAgents(){
  const r = await fetch('/api/v1/agents');
  const data = await r.json();
  const agents = data.agents || [];
  let online=0,pending=0,rejected=0,blocked=0;
  for(const a of agents){
    if(a.online) online++;
    if(a.admission_status==='ADMISSION_STATUS_PENDING') pending++;
    if(a.admission_status==='ADMISSION_STATUS_REJECTED') rejected++;
    if(a.admission_status==='ADMISSION_STATUS_BLOCKED') blocked++;
  }
  $('c-total').textContent = agents.length;
  $('c-online').textContent = online;
  $('c-pending').textContent = pending;
  $('c-rejected').textContent = rejected;
  $('c-blocked').textContent = blocked;

  const tbody = $('agents-body');
  if(!agents.length){ tbody.innerHTML='<tr><td colspan="8" class="muted">No agents registered yet. Start an agent to see it appear.</td></tr>'; return; }
  tbody.innerHTML = agents.map(a=>{
    const st = (a.admission_status||'').replace('ADMISSION_STATUS_','');
    const conn = a.online ? pill('ONLINE','ONLINE') : pill('OFFLINE','OFFLINE');
    const caps = (a.capabilities||[]).map(c=>'<span class="small">'+esc(c)+'</span>').join(', ');
    return '<tr>'+
      '<td>'+pill(st,st)+'<div style="margin-top:4px">'+conn+'</div></td>'+
      '<td><strong>'+esc(a.agent_id)+'</strong><div class="small muted">'+esc(a.status_reason||'')+'</div></td>'+
      '<td>'+esc(a.cluster)+'<div class="small muted">'+esc(a.node_name)+'</div></td>'+
      '<td>'+esc(a.agent_version)+'<div class="small muted">'+esc(a.os)+'/'+esc(a.arch)+'</div></td>'+
      '<td>'+esc(a.node_ip||'-')+'</td>'+
      '<td>'+caps+'</td>'+
      '<td>'+fmtTs(a.last_heartbeat_at)+'</td>'+
      '<td>'+
        '<div style="display:flex;gap:4px;flex-wrap:wrap">'+
          '<button class="sm" onclick="prefill(\''+esc(a.agent_id)+'\')">Select</button>'+
          '<button class="sm" onclick="quickAdmit(\''+esc(a.agent_id)+'\',\'ACCEPTED\')">Accept</button>'+
          '<button class="warn sm" onclick="quickAdmit(\''+esc(a.agent_id)+'\',\'REJECTED\')">Reject</button>'+
        '</div>'+
      '</td>'+
    '</tr>';
  }).join('');
}

function prefill(id){ $('adm-agent').value=id; $('fg-agent').value=id; loadFeatures(); msg('Selected '+id); }
function msg(t){ $('msg').textContent=t; }

async function admit(status){
  const agent = $('adm-agent').value.trim();
  const reason = $('adm-reason').value.trim() || 'Operator action from console';
  if(!agent){ msg('Enter agent_id'); return; }
  const r = await fetch('/api/v1/agents/'+encodeURIComponent(agent)+'/admission',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({status,reason,actor:'console-operator'})});
  const data = await r.json();
  msg((r.ok?'OK: ':'Error: ')+JSON.stringify(data.agent?{agent:data.agent.agent_id,status:data.agent.admission_status,online:data.agent.online}:data));
  loadAgents(); loadBlocklist();
}
async function quickAdmit(agent,status){ $('adm-agent').value=agent; await admit(status); }

async function loadFeatures(){
  const agent = $('fg-agent').value.trim();
  if(!agent){ msg('Enter agent_id for features'); return; }
  const r = await fetch('/api/v1/agents/'+encodeURIComponent(agent)+'/features');
  const d = await r.json();
  if(!r.ok){ msg('Error: '+JSON.stringify(d)); return; }
  $('f_workloads').checked=!!d.collect_workloads;
  $('f_services').checked=!!d.collect_services;
  $('f_secrets').checked=!!d.collect_secrets;
  $('f_configmaps').checked=!!d.collect_configmaps;
  $('f_netpol').checked=!!d.collect_network_policies;
  $('f_metrics').checked=!!d.collect_pod_metrics;
  $('f_rollouts').checked=!!d.allow_rollout_execution;
  $('f_scale').checked=!!d.allow_scale_restart;
  $('f_destructive').checked=!!d.allow_destructive_actions;
  $('f_diag').checked=!!d.enable_live_diagnostics;
  $('f_interval').value=d.collection_interval_seconds||15;
  $('f_tail').value=d.diagnostic_log_tail_lines||100;
  msg('Loaded features for '+agent+' (version '+d.config_version+')');
}

async function saveFeatures(){
  const agent = $('fg-agent').value.trim();
  if(!agent){ msg('Enter agent_id for features'); return; }
  const body = {
    collect_workloads:$('f_workloads').checked,
    collect_services:$('f_services').checked,
    collect_secrets:$('f_secrets').checked,
    collect_configmaps:$('f_configmaps').checked,
    collect_network_policies:$('f_netpol').checked,
    collect_pod_metrics:$('f_metrics').checked,
    allow_rollout_execution:$('f_rollouts').checked,
    allow_scale_restart:$('f_scale').checked,
    allow_destructive_actions:$('f_destructive').checked,
    enable_live_diagnostics:$('f_diag').checked,
    collection_interval_seconds:parseInt($('f_interval').value||'15',10),
    diagnostic_log_tail_lines:parseInt($('f_tail').value||'100',10),
    actor:'console-operator', reason:'updated from web console'
  };
  const r = await fetch('/api/v1/agents/'+encodeURIComponent(agent)+'/features',{method:'PUT',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  const d = await r.json();
  msg((r.ok?'Saved: ':'Error: ')+JSON.stringify({pushed:d.pushed_to_agent,version:d.features?d.features.config_version:null,push_error:d.push_error||null}));
  loadAgents();
}

async function loadBlocklist(){
  const r = await fetch('/api/v1/agent-blocklist');
  const d = await r.json();
  const items = d.items||[];
  if(!items.length){ $('blocklist').innerHTML='<span class="muted">No blocklist entries.</span>'; return; }
  $('blocklist').innerHTML = items.map(b=>
    '<div style="margin-bottom:6px">#'+b.id+' <strong>'+esc(b.identifier_type)+'</strong>='+esc(b.identifier_value)+' <span class="muted">('+esc(b.reason)+')</span> '+
    '<button class="ghost sm" onclick="delBlock('+b.id+')">remove</button></div>'
  ).join('');
}

async function addBlock(){
  const body={identifier_type:$('bl-type').value, identifier_value:$('bl-value').value.trim(), reason:$('bl-reason').value.trim(), blocked_by:'console-operator'};
  const r = await fetch('/api/v1/agent-blocklist',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  const d = await r.json();
  msg((r.ok?'Blocked: ':'Error: ')+JSON.stringify(d));
  $('bl-value').value=''; $('bl-reason').value='';
  loadBlocklist(); loadAgents();
}
async function delBlock(id){
  const r = await fetch('/api/v1/agent-blocklist/'+id,{method:'DELETE'});
  msg(r.status===204?'Blocklist entry removed':'Error removing entry');
  loadBlocklist(); loadAgents();
}

loadAgents(); loadBlocklist();
setInterval(loadAgents, 3000);
setInterval(()=>{$('clock').textContent=new Date().toLocaleString();},1000);
</script>
</body>
</html>`
