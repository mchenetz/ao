package orchestrator

import (
	"encoding/json"
	"hash/fnv"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mchenetz/ao/internal/api"

	"github.com/go-chi/chi/v5"
	chim "github.com/go-chi/chi/v5/middleware"
)

type Server struct {
	store            *Store
	queue            JobQueue
	cfg              Config
	metrics          *Metrics
	limiter          *ipLimiter
	idem             *idempotencyCache
	failoverOverride map[string]time.Time
}

func NewServer(store *Store, queue JobQueue, cfg Config) *Server {
	if cfg.DefaultTenant == "" {
		cfg.DefaultTenant = "default"
	}
	rps := cfg.RateLimitRPS
	if rps <= 0 {
		rps = 50
	}
	burst := cfg.RateLimitBurst
	if burst <= 0 {
		burst = 100
	}
	return &Server{
		store:            store,
		queue:            queue,
		cfg:              cfg,
		metrics:          NewMetrics(),
		limiter:          newIPLimiter(rps, burst),
		idem:             newIdempotencyCache(),
		failoverOverride: map[string]time.Time{},
	}
}

func (s *Server) paginationSecret() string {
	if len(s.cfg.PaginationTokenSecrets) > 0 {
		return s.cfg.PaginationTokenSecrets[0]
	}
	if strings.TrimSpace(s.cfg.JWTSecret) != "" {
		return s.cfg.JWTSecret
	}
	if strings.TrimSpace(s.cfg.APIKey) != "" {
		return s.cfg.APIKey
	}
	return "orchestrator-dev-pagination-secret"
}

func (s *Server) paginationVerifySecrets() []string {
	if len(s.cfg.PaginationTokenSecrets) > 0 {
		out := make([]string, 0, len(s.cfg.PaginationTokenSecrets))
		for _, v := range s.cfg.PaginationTokenSecrets {
			if strings.TrimSpace(v) != "" {
				out = append(out, strings.TrimSpace(v))
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return []string{s.paginationSecret()}
}

func (s *Server) tenantOwned(tenantID string) bool {
	if until, ok := s.failoverOverride[tenantID]; ok && time.Now().UTC().Before(until) {
		return true
	}
	return ownsTenant(tenantID, s.cfg.ShardIndex, s.cfg.ShardTotal)
}

func (s *Server) requireTenantOwnership(w http.ResponseWriter, tenantID string) bool {
	if s.tenantOwned(tenantID) {
		return true
	}
	writeConflict(w, "tenant is owned by a different shard", map[string]interface{}{
		"tenantId":   tenantID,
		"ownerShard": ownerShardForTenant(tenantID, s.cfg.ShardTotal),
		"shardIndex": s.cfg.ShardIndex,
		"shardTotal": s.cfg.ShardTotal,
		"clusterId":  s.cfg.ClusterID,
	})
	return false
}

func (s *Server) Router() http.Handler {
	r := chi.NewRouter()
	r.Use(chim.RequestID)
	r.Use(chim.Timeout(20 * time.Second))
	r.Use(s.observabilityMiddleware)
	r.Use(s.rateLimitMiddleware)
	r.Use(s.authMiddleware)
	r.Use(s.rbacMiddleware)
	r.Use(s.admissionMiddleware)
	r.Use(s.idempotencyMiddleware)

	r.Get("/healthz", s.health)
	r.Get("/metrics", s.metricsHandler)
	r.Get("/openapi.yaml", s.openapi)

	r.Post("/agents", s.createAgent)
	r.Get("/agents", s.listAgents)
	r.Post("/agents/{name}/rollout", s.updateAgentRollout)

	r.Post("/tools", s.createTool)
	r.Get("/tools", s.listTools)

	r.Post("/guardrail-policies", s.createGuardrail)
	r.Get("/guardrail-policies", s.listGuardrails)

	r.Post("/memory-policies", s.createMemoryPolicy)
	r.Get("/memory-policies", s.listMemoryPolicies)
	r.Get("/policy-audits", s.listPolicyAudits)

	r.Post("/agent-runs", s.createRun)
	r.Get("/agent-runs", s.listRuns)
	r.Get("/agent-runs/{name}", s.getRun)
	r.Post("/agent-runs/{name}/approvals", s.decideApproval)
	r.Post("/agent-runs/{name}/replay", s.replayRun)
	r.Post("/agent-runs/{name}/cancel", s.cancelRun)
	r.Post("/agent-runs/{name}/retry-task", s.retryTask)
	r.Get("/agent-runs/{name}/events", s.getRunEvents)
	r.Get("/queue/dlq", s.listDLQ)
	r.Post("/queue/dlq/{id}/replay", s.replayDLQ)
	r.Post("/queue/dlq/{id}/discard", s.discardDLQ)
	r.Get("/federation/tenants/{tenant}/owner", s.getTenantOwner)
	r.Get("/federation/tenants/{tenant}/snapshot", s.getTenantSnapshot)
	r.Post("/federation/tenants/{tenant}/replicate", s.replicateTenantSnapshot)
	r.Post("/federation/tenants/{tenant}/failover", s.failoverTenant)

	return r
}

func (s *Server) tenantID(r *http.Request) string {
	if tenant, ok := r.Context().Value(tenantContextKey).(string); ok && strings.TrimSpace(tenant) != "" {
		return tenant
	}
	if tenant := strings.TrimSpace(r.Header.Get("X-Tenant-ID")); tenant != "" {
		return tenant
	}
	return s.cfg.DefaultTenant
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) metricsHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	w.WriteHeader(http.StatusOK)
	base := s.metrics.PrometheusText()
	_, _ = w.Write([]byte(base))
	if s.store != nil {
		for k, v := range s.store.SLAMetrics() {
			_, _ = w.Write([]byte(k + " " + strconv.FormatFloat(v, 'f', -1, 64) + "\n"))
		}
	}
}

func (s *Server) openapi(w http.ResponseWriter, _ *http.Request) {
	data, err := os.ReadFile("openapi.yaml")
	if err != nil {
		writeErr(w, http.StatusNotFound, "openapi spec not found")
		return
	}
	w.Header().Set("Content-Type", "application/yaml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

type createAgentRequest struct {
	Name               string                 `json:"name"`
	ModelPolicy        map[string]interface{} `json:"modelPolicy"`
	InstructionsRef    string                 `json:"instructionsRef"`
	Tools              []string               `json:"tools"`
	GuardrailPolicyRef string                 `json:"guardrailPolicyRef"`
	MemoryPolicyRef    string                 `json:"memoryPolicyRef"`
	Scheduling         map[string]interface{} `json:"scheduling"`
	Rollout            map[string]interface{} `json:"rollout"`
	TenantID           string                 `json:"tenantId"`
}

func (s *Server) createAgent(w http.ResponseWriter, r *http.Request) {
	var req createAgentRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Name == "" || req.InstructionsRef == "" {
		writeErr(w, http.StatusBadRequest, "name and instructionsRef are required")
		return
	}
	tenantID := req.TenantID
	if tenantID == "" {
		tenantID = s.tenantID(r)
	}
	if !s.requireTenantOwnership(w, tenantID) {
		return
	}
	rolloutMode := strings.ToLower(defaultString(getString(req.Rollout, "mode"), "none"))
	canaryRef := strings.TrimSpace(getString(req.Rollout, "canaryRef"))
	activeRef := strings.TrimSpace(getString(req.Rollout, "activeRef"))
	canaryWeight := getInt(req.Rollout, "canaryWeight", 0)

	agent := &Agent{
		TenantID:           tenantID,
		Name:               req.Name,
		PreferredModels:    getStringSlice(req.ModelPolicy, "preferredModels"),
		MaxTokensPerRun:    getInt(req.ModelPolicy, "maxTokensPerRun", 200000),
		MaxCostUSD:         getFloat(req.ModelPolicy, "maxCostUsd", 5.0),
		InstructionsRef:    req.InstructionsRef,
		Tools:              req.Tools,
		GuardrailPolicyRef: req.GuardrailPolicyRef,
		MemoryPolicyRef:    req.MemoryPolicyRef,
		RequiredPool:       strings.TrimSpace(getString(req.Scheduling, "requiredPool")),
		MaxConcurrentRuns:  getInt(req.Scheduling, "maxConcurrentRuns", 0),
		CPURequestMilli:    getInt(req.Scheduling, "cpuRequestMilli", 0),
		MemoryRequestMB:    getInt(req.Scheduling, "memoryRequestMb", 0),
		Priority:           getInt(req.Scheduling, "priority", 0),
		AntiAffinityKey:    strings.TrimSpace(getString(req.Scheduling, "antiAffinityKey")),
		RolloutMode:        rolloutMode,
		CanaryRef:          canaryRef,
		CanaryWeight:       canaryWeight,
		ActiveRef:          activeRef,
		AutoPromote:        getBool(req.Rollout, "autoPromote", false),
		AutoRollback:       getBool(req.Rollout, "autoRollback", true),
		PromoteStepPercent: getInt(req.Rollout, "promoteStepPercent", 10),
		MinRolloutSamples:  getInt(req.Rollout, "minRolloutSamples", 10),
		FailureThreshold:   getFloat(req.Rollout, "failureThreshold", 0.2),
	}

	if err := s.store.CreateAgent(agent); err != nil {
		writeErr(w, http.StatusConflict, "Agent already exists")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"name": agent.Name})
}

func (s *Server) listAgents(w http.ResponseWriter, r *http.Request) {
	agents := s.store.ListAgents(s.tenantID(r))
	resp := make([]map[string]interface{}, 0, len(agents))
	for _, a := range agents {
		resp = append(resp, map[string]interface{}{
			"tenantId":           a.TenantID,
			"name":               a.Name,
			"tools":              a.Tools,
			"guardrailPolicyRef": a.GuardrailPolicyRef,
			"requiredPool":       emptyToNil(a.RequiredPool),
			"maxConcurrentRuns":  a.MaxConcurrentRuns,
			"cpuRequestMilli":    a.CPURequestMilli,
			"memoryRequestMb":    a.MemoryRequestMB,
			"priority":           a.Priority,
			"antiAffinityKey":    emptyToNil(a.AntiAffinityKey),
			"rolloutMode":        emptyToNil(a.RolloutMode),
			"canaryRef":          emptyToNil(a.CanaryRef),
			"canaryWeight":       a.CanaryWeight,
			"activeRef":          emptyToNil(a.ActiveRef),
			"autoPromote":        a.AutoPromote,
			"autoRollback":       a.AutoRollback,
			"promoteStepPercent": a.PromoteStepPercent,
			"minRolloutSamples":  a.MinRolloutSamples,
			"failureThreshold":   a.FailureThreshold,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

type rolloutUpdateRequest struct {
	Mode         string   `json:"mode"`
	CanaryRef    string   `json:"canaryRef"`
	CanaryWeight int      `json:"canaryWeight"`
	ActiveRef    string   `json:"activeRef"`
	AutoPromote  *bool    `json:"autoPromote,omitempty"`
	AutoRollback *bool    `json:"autoRollback,omitempty"`
	PromoteStep  *int     `json:"promoteStepPercent,omitempty"`
	MinSamples   *int     `json:"minRolloutSamples,omitempty"`
	FailureThr   *float64 `json:"failureThreshold,omitempty"`
}

func (s *Server) updateAgentRollout(w http.ResponseWriter, r *http.Request) {
	tenantID := s.tenantID(r)
	if !s.requireTenantOwnership(w, tenantID) {
		return
	}
	name := chi.URLParam(r, "name")
	var req rolloutUpdateRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	if mode == "" {
		mode = "none"
	}
	if mode != "none" && mode != "canary" && mode != "bluegreen" {
		writeErr(w, http.StatusBadRequest, "rollout mode must be one of: none, canary, bluegreen")
		return
	}
	status := http.StatusOK
	resp := map[string]interface{}{}
	s.store.WithLock(func() {
		agent, ok := s.store.agentsByName[scopedKey(tenantID, name)]
		if !ok {
			status = http.StatusNotFound
			resp = map[string]interface{}{"detail": "Agent not found"}
			return
		}
		if mode == "canary" {
			if strings.TrimSpace(req.CanaryRef) == "" || req.CanaryWeight <= 0 || req.CanaryWeight > 100 {
				status = http.StatusBadRequest
				resp = map[string]interface{}{"detail": "canaryRef and canaryWeight(1-100) required for canary mode"}
				return
			}
		}
		if mode == "bluegreen" && strings.TrimSpace(req.ActiveRef) == "" {
			status = http.StatusBadRequest
			resp = map[string]interface{}{"detail": "activeRef required for bluegreen mode"}
			return
		}
		agent.RolloutMode = mode
		agent.CanaryRef = strings.TrimSpace(req.CanaryRef)
		agent.CanaryWeight = req.CanaryWeight
		agent.ActiveRef = strings.TrimSpace(req.ActiveRef)
		if req.AutoPromote != nil {
			agent.AutoPromote = *req.AutoPromote
		}
		if req.AutoRollback != nil {
			agent.AutoRollback = *req.AutoRollback
		}
		if req.PromoteStep != nil && *req.PromoteStep > 0 && *req.PromoteStep <= 100 {
			agent.PromoteStepPercent = *req.PromoteStep
		}
		if req.MinSamples != nil && *req.MinSamples > 0 {
			agent.MinRolloutSamples = *req.MinSamples
		}
		if req.FailureThr != nil && *req.FailureThr >= 0 && *req.FailureThr <= 1 {
			agent.FailureThreshold = *req.FailureThr
		}
		_ = s.store.saveLocked()
		resp = map[string]interface{}{
			"name":               agent.Name,
			"rolloutMode":        agent.RolloutMode,
			"canaryRef":          emptyToNil(agent.CanaryRef),
			"canaryWeight":       agent.CanaryWeight,
			"activeRef":          emptyToNil(agent.ActiveRef),
			"autoPromote":        agent.AutoPromote,
			"autoRollback":       agent.AutoRollback,
			"promoteStepPercent": agent.PromoteStepPercent,
			"minRolloutSamples":  agent.MinRolloutSamples,
			"failureThreshold":   agent.FailureThreshold,
		}
	})
	writeJSON(w, status, resp)
}

type createToolRequest struct {
	Name         string                 `json:"name"`
	Runtime      string                 `json:"runtime"`
	AuthRef      string                 `json:"authRef"`
	Endpoint     string                 `json:"endpoint"`
	TimeoutMS    int                    `json:"timeoutMs"`
	Idempotent   *bool                  `json:"idempotent"`
	RiskLevel    string                 `json:"riskLevel"`
	EgressPolicy map[string]interface{} `json:"egressPolicy"`
	TenantID     string                 `json:"tenantId"`
}

func (s *Server) createTool(w http.ResponseWriter, r *http.Request) {
	var req createToolRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Name == "" || req.AuthRef == "" {
		writeErr(w, http.StatusBadRequest, "name and authRef are required")
		return
	}
	idempotent := true
	if req.Idempotent != nil {
		idempotent = *req.Idempotent
	}
	tenantID := req.TenantID
	if tenantID == "" {
		tenantID = s.tenantID(r)
	}
	if !s.requireTenantOwnership(w, tenantID) {
		return
	}
	tool := &Tool{
		TenantID:     tenantID,
		Name:         req.Name,
		Runtime:      defaultString(req.Runtime, "http-proxy"),
		AuthRef:      req.AuthRef,
		Endpoint:     strings.TrimSpace(req.Endpoint),
		TimeoutMS:    defaultInt(req.TimeoutMS, 15000),
		Idempotent:   idempotent,
		RiskLevel:    defaultString(req.RiskLevel, "medium"),
		AllowDomains: getStringSlice(req.EgressPolicy, "allowDomains"),
	}
	if err := s.store.CreateTool(tool); err != nil {
		writeErr(w, http.StatusConflict, "Tool already exists")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"name": tool.Name})
}

func (s *Server) listTools(w http.ResponseWriter, r *http.Request) {
	tools := s.store.ListTools(s.tenantID(r))
	resp := make([]map[string]interface{}, 0, len(tools))
	for _, t := range tools {
		resp = append(resp, map[string]interface{}{
			"tenantId":     t.TenantID,
			"name":         t.Name,
			"runtime":      t.Runtime,
			"endpoint":     emptyToNil(t.Endpoint),
			"riskLevel":    t.RiskLevel,
			"allowDomains": t.AllowDomains,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

type createGuardrailRequest struct {
	Name     string                   `json:"name"`
	Rules    []map[string]interface{} `json:"rules"`
	TenantID string                   `json:"tenantId"`
}

func (s *Server) createGuardrail(w http.ResponseWriter, r *http.Request) {
	var req createGuardrailRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Name == "" {
		writeErr(w, http.StatusBadRequest, "name is required")
		return
	}
	tenantID := req.TenantID
	if tenantID == "" {
		tenantID = s.tenantID(r)
	}
	if !s.requireTenantOwnership(w, tenantID) {
		return
	}
	if err := s.store.CreateGuardrail(&GuardrailPolicy{TenantID: tenantID, Name: req.Name, Rules: req.Rules}); err != nil {
		writeErr(w, http.StatusConflict, "GuardrailPolicy already exists")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"name": req.Name})
}

func (s *Server) listGuardrails(w http.ResponseWriter, r *http.Request) {
	rows := s.store.ListGuardrails(s.tenantID(r))
	resp := make([]map[string]interface{}, 0, len(rows))
	for _, g := range rows {
		resp = append(resp, map[string]interface{}{"tenantId": g.TenantID, "name": g.Name, "rules": g.Rules})
	}
	writeJSON(w, http.StatusOK, resp)
}

type createMemoryPolicyRequest struct {
	Name          string                 `json:"name"`
	Namespaces    []string               `json:"namespaces"`
	Retrieval     map[string]interface{} `json:"retrieval"`
	RetentionDays map[string]interface{} `json:"retentionDays"`
	WriteFilters  map[string]interface{} `json:"writeFilters"`
	TenantID      string                 `json:"tenantId"`
}

func (s *Server) createMemoryPolicy(w http.ResponseWriter, r *http.Request) {
	var req createMemoryPolicyRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Name == "" {
		writeErr(w, http.StatusBadRequest, "name is required")
		return
	}
	tenantID := req.TenantID
	if tenantID == "" {
		tenantID = s.tenantID(r)
	}
	if !s.requireTenantOwnership(w, tenantID) {
		return
	}
	if err := s.store.CreateMemoryPolicy(&MemoryPolicy{
		TenantID:      tenantID,
		Name:          req.Name,
		Namespaces:    req.Namespaces,
		Retrieval:     req.Retrieval,
		RetentionDays: req.RetentionDays,
		WriteFilters:  req.WriteFilters,
	}); err != nil {
		writeErr(w, http.StatusConflict, "MemoryPolicy already exists")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"name": req.Name})
}

func (s *Server) listMemoryPolicies(w http.ResponseWriter, r *http.Request) {
	rows := s.store.ListMemoryPolicies(s.tenantID(r))
	resp := make([]map[string]interface{}, 0, len(rows))
	for _, m := range rows {
		resp = append(resp, map[string]interface{}{"tenantId": m.TenantID, "name": m.Name, "namespaces": m.Namespaces})
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) listPolicyAudits(w http.ResponseWriter, r *http.Request) {
	tenantID := s.tenantID(r)
	runName := strings.TrimSpace(r.URL.Query().Get("run"))
	audits := s.store.ListPolicyAudits(tenantID, runName)
	resp := make([]map[string]interface{}, 0, len(audits))
	for _, a := range audits {
		resp = append(resp, map[string]interface{}{
			"id":        a.ID,
			"tenantId":  a.TenantID,
			"runId":     a.RunID,
			"taskId":    a.TaskID,
			"decision":  a.Decision,
			"ruleRef":   emptyToNil(a.RuleRef),
			"inputHash": emptyToNil(a.InputHash),
			"actor":     emptyToNil(a.Actor),
			"createdAt": a.CreatedAt,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

type createRunRequest struct {
	Name        string                 `json:"name"`
	AgentRef    string                 `json:"agentRef"`
	Goal        string                 `json:"goal"`
	Inputs      map[string]interface{} `json:"inputs"`
	Constraints map[string]interface{} `json:"constraints"`
	TenantID    string                 `json:"tenantId"`
}

func (s *Server) createRun(w http.ResponseWriter, r *http.Request) {
	var req createRunRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Name == "" || req.AgentRef == "" || req.Goal == "" {
		writeErr(w, http.StatusBadRequest, "name, agentRef, and goal are required")
		return
	}
	tenantID := req.TenantID
	if tenantID == "" {
		tenantID = s.tenantID(r)
	}
	if !s.requireTenantOwnership(w, tenantID) {
		return
	}
	agent, ok := s.store.GetAgent(tenantID, req.AgentRef)
	if !ok {
		writeErr(w, http.StatusNotFound, "Agent not found")
		return
	}
	resolvedAgentRef := s.resolveAgentRef(agent, req.Name)
	if _, ok := s.store.GetAgent(tenantID, resolvedAgentRef); !ok {
		writeErr(w, http.StatusNotFound, "Resolved rollout agent not found")
		return
	}
	err := s.store.CreateRun(&AgentRun{
		TenantID:          tenantID,
		Name:              req.Name,
		RequestedAgentRef: req.AgentRef,
		AgentRef:          resolvedAgentRef,
		Goal:              req.Goal,
		Inputs:            req.Inputs,
		Constraints:       req.Constraints,
		Phase:             PhasePending,
	})
	if err != nil {
		writeConflict(w, "resource already exists", map[string]interface{}{"resource": "AgentRun", "name": req.Name})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"name": req.Name, "phase": string(PhasePending), "agentRef": resolvedAgentRef})
}

func (s *Server) resolveAgentRef(agent *Agent, runName string) string {
	mode := strings.ToLower(strings.TrimSpace(agent.RolloutMode))
	switch mode {
	case "bluegreen":
		if strings.TrimSpace(agent.ActiveRef) != "" {
			return strings.TrimSpace(agent.ActiveRef)
		}
	case "canary":
		ref := strings.TrimSpace(agent.CanaryRef)
		if ref == "" || agent.CanaryWeight <= 0 {
			return agent.Name
		}
		if agent.CanaryWeight >= 100 {
			return ref
		}
		h := fnv32a(agent.TenantID + ":" + runName)
		if int(h%100) < agent.CanaryWeight {
			return ref
		}
	}
	return agent.Name
}

func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) {
	runs := s.store.ListRuns(s.tenantID(r))
	sort.Slice(runs, func(i, j int) bool { return runs[i].CreatedAt.After(runs[j].CreatedAt) })
	resp := make([]api.RunSummary, 0, len(runs))
	for _, run := range runs {
		phase := string(run.Phase)
		cost := float32(run.CostUSD)
		resp = append(resp, api.RunSummary{
			TenantId:          stringPtr(run.TenantID),
			Name:              stringPtr(run.Name),
			AgentRef:          stringPtr(run.AgentRef),
			Version:           intPtr(run.Version),
			Phase:             &phase,
			CurrentTask:       optionalStringPtr(run.CurrentTask),
			CostUsd:           &cost,
			FailureReason:     optionalStringPtr(run.FailureReason),
			CancelRequestedAt: run.CancelRequestedAt,
			CancelEffectiveAt: run.CancelEffectiveAt,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	run, ok := s.store.GetRun(s.tenantID(r), name)
	if !ok {
		writeErr(w, http.StatusNotFound, "AgentRun not found")
		return
	}
	tasks := make([]api.TaskSummary, 0, len(run.Tasks))
	for _, t := range run.Tasks {
		status := string(t.Status)
		tasks = append(tasks, api.TaskSummary{
			Key:              stringPtr(t.Key),
			Status:           &status,
			Version:          intPtr(t.Version),
			Attempts:         intPtr(t.Attempts),
			RequiresApproval: boolPtr(t.RequiresApproval),
			BlockedAction:    optionalStringPtr(t.BlockedAction),
			Output:           optionalStringPtr(t.Output),
		})
	}
	phase := string(run.Phase)
	cost := float32(run.CostUSD)
	writeJSON(w, http.StatusOK, api.RunDetail{
		TenantId:          stringPtr(run.TenantID),
		Name:              stringPtr(run.Name),
		AgentRef:          stringPtr(run.AgentRef),
		Version:           intPtr(run.Version),
		Phase:             &phase,
		Goal:              stringPtr(run.Goal),
		CurrentTask:       optionalStringPtr(run.CurrentTask),
		CostUsd:           &cost,
		FailureReason:     optionalStringPtr(run.FailureReason),
		CancelRequestedAt: run.CancelRequestedAt,
		CancelEffectiveAt: run.CancelEffectiveAt,
		Tasks:             &tasks,
	})
}

type approvalRequest struct {
	Decision            string `json:"decision"`
	Actor               string `json:"actor"`
	ExpectedRunVersion  int    `json:"expectedRunVersion"`
	ExpectedTaskVersion int    `json:"expectedTaskVersion"`
}

func (s *Server) decideApproval(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	tenantID := s.tenantID(r)
	if !s.requireTenantOwnership(w, tenantID) {
		return
	}
	var req approvalRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	decision := strings.ToLower(req.Decision)
	if decision != "approved" && decision != "rejected" {
		writeErr(w, http.StatusBadRequest, "decision must be approved or rejected")
		return
	}

	status := http.StatusOK
	resp := map[string]interface{}{}
	actor := strings.TrimSpace(req.Actor)
	if actor == "" {
		if sub, ok := r.Context().Value(subjectContextKey).(string); ok && sub != "" {
			actor = sub
		} else {
			actor = "system"
		}
	}
	s.store.WithLock(func() {
		run, ok := s.store.findRunLocked(tenantID, name)
		if !ok {
			status = http.StatusNotFound
			resp = map[string]interface{}{"detail": "AgentRun not found"}
			return
		}
		var waiting *Task
		for _, t := range run.Tasks {
			if t.Status == TaskWaitingApproval {
				waiting = t
				break
			}
		}
		if waiting == nil {
			status = http.StatusConflict
			resp = map[string]interface{}{"detail": "No task waiting for approval"}
			return
		}
		if req.ExpectedRunVersion > 0 && run.Version != req.ExpectedRunVersion {
			status = http.StatusConflict
			resp = map[string]interface{}{"detail": "run version mismatch", "entity": "run", "currentVersion": run.Version}
			return
		}
		if req.ExpectedTaskVersion > 0 && waiting.Version != req.ExpectedTaskVersion {
			status = http.StatusConflict
			resp = map[string]interface{}{"detail": "task version mismatch", "entity": "task", "currentVersion": waiting.Version}
			return
		}
		d := DecisionApproved
		if decision == "rejected" {
			d = DecisionRejected
		}
		s.store.createApprovalLocked(run, waiting, d, actor)
		s.store.createPolicyAuditLocked(run, waiting, string(d), "human-approval", hashString(waiting.Prompt), actor)
		if d == DecisionApproved {
			if !setTaskStatus(waiting, TaskReady) {
				status = http.StatusConflict
				resp = map[string]interface{}{"detail": "invalid task transition"}
				return
			}
			waiting.RequiresApproval = false
			waiting.ApprovalGranted = true
			waiting.BlockedAction = ""
			s.store.appendRunEventLocked(run, waiting.ID, "task_transition", map[string]interface{}{"status": waiting.Status, "version": waiting.Version})
			if !setRunPhase(run, PhaseRunning) {
				status = http.StatusConflict
				resp = map[string]interface{}{"detail": "invalid run transition"}
				return
			}
			s.store.appendRunEventLocked(run, waiting.ID, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
		} else {
			if !setTaskStatus(waiting, TaskFailed) {
				status = http.StatusConflict
				resp = map[string]interface{}{"detail": "invalid task transition"}
				return
			}
			if !setRunPhase(run, PhaseFailed) {
				status = http.StatusConflict
				resp = map[string]interface{}{"detail": "invalid run transition"}
				return
			}
			s.store.appendRunEventLocked(run, waiting.ID, "task_transition", map[string]interface{}{"status": waiting.Status, "version": waiting.Version})
			s.store.appendRunEventLocked(run, waiting.ID, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
			run.FailureReason = "Approval rejected"
			s.store.markDLQLocked(run.ID, run.FailureReason)
		}
		run.UpdatedAt = time.Now().UTC()
		_ = s.store.saveLocked()
		resp = map[string]interface{}{"run": run.Name, "decision": d, "phase": run.Phase}
	})
	if status != http.StatusOK {
		writeJSON(w, status, resp)
		return
	}
	writeJSON(w, status, resp)
}

type replayRequest struct {
	NewGoal             string                 `json:"newGoal"`
	OverrideConstraints map[string]interface{} `json:"overrideConstraints"`
}

func (s *Server) replayRun(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	tenantID := s.tenantID(r)
	if !s.requireTenantOwnership(w, tenantID) {
		return
	}
	var req replayRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	status := http.StatusOK
	resp := map[string]interface{}{}
	s.store.WithLock(func() {
		run, ok := s.store.findRunLocked(tenantID, name)
		if !ok {
			status = http.StatusNotFound
			resp = map[string]interface{}{"detail": "AgentRun not found"}
			return
		}
		if run.Phase != PhaseFailed && run.Phase != PhaseCancelled {
			status = http.StatusConflict
			resp = map[string]interface{}{"detail": "Replay is only valid for failed/cancelled runs"}
			return
		}
		replayName := name + "-replay"
		if _, exists := s.store.runsByName[scopedKey(tenantID, replayName)]; exists {
			replayName = replayName + "-2"
		}
		goal := run.Goal
		if req.NewGoal != "" {
			goal = req.NewGoal
		}
		constraints := run.Constraints
		if req.OverrideConstraints != nil {
			constraints = req.OverrideConstraints
		}
		newRun := &AgentRun{
			TenantID:    tenantID,
			Name:        replayName,
			AgentRef:    run.AgentRef,
			Goal:        goal,
			Inputs:      run.Inputs,
			Constraints: constraints,
			Phase:       PhasePending,
		}
		if err := s.store.CreateRun(newRun); err != nil {
			status = http.StatusConflict
			resp = map[string]interface{}{"detail": "Replay run already exists"}
			return
		}
		resp = map[string]interface{}{"name": replayName, "phase": PhasePending}
	})
	writeJSON(w, status, resp)
}

func (s *Server) cancelRun(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	tenantID := s.tenantID(r)
	if !s.requireTenantOwnership(w, tenantID) {
		return
	}
	expectedVersion := 0
	if v := strings.TrimSpace(r.URL.Query().Get("expectedVersion")); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil {
			expectedVersion = parsed
		}
	}
	status := http.StatusOK
	resp := map[string]interface{}{}
	s.store.WithLock(func() {
		run, ok := s.store.findRunLocked(tenantID, name)
		if !ok {
			status = http.StatusNotFound
			resp = map[string]interface{}{"detail": "AgentRun not found"}
			return
		}
		if expectedVersion > 0 && run.Version != expectedVersion {
			status = http.StatusConflict
			resp = map[string]interface{}{"detail": "run version mismatch", "entity": "run", "currentVersion": run.Version}
			return
		}
		if !setRunPhase(run, PhaseCancelled) {
			status = http.StatusConflict
			resp = map[string]interface{}{"detail": "Run cannot be cancelled in current phase"}
			return
		}
		now := time.Now().UTC()
		run.CancelRequestedAt = &now
		run.CancelEffectiveAt = &now
		s.store.appendRunEventLocked(run, 0, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
		run.UpdatedAt = time.Now().UTC()
		_ = s.store.saveLocked()
		resp = map[string]interface{}{"name": run.Name, "phase": run.Phase}
	})
	writeJSON(w, status, resp)
}

type retryTaskRequest struct {
	TaskKey             string `json:"taskKey"`
	ExpectedRunVersion  int    `json:"expectedRunVersion"`
	ExpectedTaskVersion int    `json:"expectedTaskVersion"`
}

func (s *Server) retryTask(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	tenantID := s.tenantID(r)
	if !s.requireTenantOwnership(w, tenantID) {
		return
	}
	var req retryTaskRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if strings.TrimSpace(req.TaskKey) == "" {
		writeErr(w, http.StatusBadRequest, "taskKey is required")
		return
	}
	status := http.StatusOK
	resp := map[string]interface{}{}
	s.store.WithLock(func() {
		run, ok := s.store.findRunLocked(tenantID, name)
		if !ok {
			status = http.StatusNotFound
			resp = map[string]interface{}{"detail": "AgentRun not found"}
			return
		}
		var target *Task
		for _, t := range run.Tasks {
			if t.Key == req.TaskKey {
				target = t
				break
			}
		}
		if target == nil {
			status = http.StatusNotFound
			resp = map[string]interface{}{"detail": "Task not found"}
			return
		}
		if req.ExpectedRunVersion > 0 && run.Version != req.ExpectedRunVersion {
			status = http.StatusConflict
			resp = map[string]interface{}{"detail": "run version mismatch", "entity": "run", "currentVersion": run.Version}
			return
		}
		if req.ExpectedTaskVersion > 0 && target.Version != req.ExpectedTaskVersion {
			status = http.StatusConflict
			resp = map[string]interface{}{"detail": "task version mismatch", "entity": "task", "currentVersion": target.Version}
			return
		}
		if target.Status != TaskFailed && target.Status != TaskWaitingApproval {
			status = http.StatusConflict
			resp = map[string]interface{}{"detail": "Task is not retryable"}
			return
		}
		target.RequiresApproval = false
		target.BlockedAction = ""
		target.ApprovalGranted = false
		if !setTaskStatus(target, TaskReady) {
			status = http.StatusConflict
			resp = map[string]interface{}{"detail": "Task transition rejected"}
			return
		}
		s.store.appendRunEventLocked(run, target.ID, "task_transition", map[string]interface{}{"status": target.Status, "version": target.Version})
		if run.Phase == PhaseFailed || run.Phase == PhaseCancelled || run.Phase == PhaseWaitingApproval {
			if setRunPhase(run, PhaseRunning) {
				s.store.appendRunEventLocked(run, target.ID, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
			}
		}
		run.FailureReason = ""
		run.UpdatedAt = time.Now().UTC()
		_ = s.store.saveLocked()
		resp = map[string]interface{}{"name": run.Name, "taskKey": target.Key, "taskStatus": target.Status, "phase": run.Phase}
	})
	writeJSON(w, status, resp)
}

func (s *Server) getRunEvents(w http.ResponseWriter, r *http.Request) {
	tenantID := s.tenantID(r)
	name := chi.URLParam(r, "name")
	limit := parseBoundedIntQuery(r, "limit", 100, 1, 500)
	cursor := parseBoundedIntQuery(r, "cursor", 0, 0, int(^uint(0)>>1))
	since, ok := parseSinceQuery(r)
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid since; expected RFC3339 timestamp")
		return
	}
	if pageToken := strings.TrimSpace(r.URL.Query().Get("pageToken")); pageToken != "" {
		payload, err := s.parsePageTokenWithRotation(pageToken)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		if payload.Kind != "run-events" || payload.TenantID != tenantID || payload.RunName != name {
			writeErr(w, http.StatusBadRequest, "page token scope mismatch")
			return
		}
		if payload.Cursor != "" {
			if v, err := strconv.Atoi(payload.Cursor); err == nil {
				cursor = v
			}
		}
		if since == nil && strings.TrimSpace(payload.SinceRFC) != "" {
			if ts, err := time.Parse(time.RFC3339Nano, payload.SinceRFC); err == nil {
				since = &ts
			}
		}
	}
	events := s.store.ListRunEvents(tenantID, name, limit, cursor, since)
	if len(events) == limit {
		last := events[len(events)-1]
		nextPayload := pageTokenPayload{
			Kind:      "run-events",
			TenantID:  tenantID,
			RunName:   name,
			Cursor:    strconv.Itoa(last.ID),
			ExpiresAt: time.Now().UTC().Add(15 * time.Minute).Unix(),
		}
		if since != nil {
			nextPayload.SinceRFC = since.UTC().Format(time.RFC3339Nano)
		}
		if token, err := buildPageToken(s.paginationSecret(), nextPayload); err == nil {
			w.Header().Set("X-Next-Page-Token", token)
		}
	}
	resp := make([]api.RunEvent, 0, len(events))
	for _, ev := range events {
		eventType := ev.Type
		payload := ev.Payload
		resp = append(resp, api.RunEvent{
			Id:        intPtr(ev.ID),
			Type:      &eventType,
			TaskId:    intPtr(ev.TaskID),
			Payload:   &payload,
			CreatedAt: &ev.CreatedAt,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) listDLQ(w http.ResponseWriter, r *http.Request) {
	if s.queue == nil {
		writeJSON(w, http.StatusOK, []QueueDLQMessage{})
		return
	}
	limit := int64(parseBoundedIntQuery(r, "limit", 100, 1, 500))
	cursor := strings.TrimSpace(r.URL.Query().Get("cursor"))
	since, ok := parseSinceQuery(r)
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid since; expected RFC3339 timestamp")
		return
	}
	if pageToken := strings.TrimSpace(r.URL.Query().Get("pageToken")); pageToken != "" {
		payload, err := s.parsePageTokenWithRotation(pageToken)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		if payload.Kind != "queue-dlq" || payload.TenantID != s.tenantID(r) {
			writeErr(w, http.StatusBadRequest, "page token scope mismatch")
			return
		}
		if payload.Cursor != "" {
			cursor = payload.Cursor
		}
		if since == nil && strings.TrimSpace(payload.SinceRFC) != "" {
			if ts, err := time.Parse(time.RFC3339Nano, payload.SinceRFC); err == nil {
				since = &ts
			}
		}
	}
	msgs, err := s.queue.ListDLQ(r.Context(), limit, cursor, since)
	if err != nil {
		writeErr(w, http.StatusBadGateway, "unable to read dlq")
		return
	}
	if int64(len(msgs)) == limit {
		last := msgs[len(msgs)-1]
		nextPayload := pageTokenPayload{
			Kind:      "queue-dlq",
			TenantID:  s.tenantID(r),
			Cursor:    last.ID,
			ExpiresAt: time.Now().UTC().Add(15 * time.Minute).Unix(),
		}
		if since != nil {
			nextPayload.SinceRFC = since.UTC().Format(time.RFC3339Nano)
		}
		if token, err := buildPageToken(s.paginationSecret(), nextPayload); err == nil {
			w.Header().Set("X-Next-Page-Token", token)
		}
	}
	resp := make([]api.DLQMessage, 0, len(msgs))
	for _, msg := range msgs {
		payload := msg.Payload
		id := msg.ID
		retries := msg.Retries
		lastErr := msg.LastError
		var firstSeen *time.Time
		if ts, ok := parseRFC3339Time(msg.FirstSeen); ok {
			firstSeen = &ts
		}
		var lastSeen *time.Time
		if ts, ok := parseRFC3339Time(msg.LastSeen); ok {
			lastSeen = &ts
		}
		resp = append(resp, api.DLQMessage{
			Id:        &id,
			Payload:   &payload,
			Retries:   &retries,
			LastError: optionalStringPtr(lastErr),
			FirstSeen: firstSeen,
			LastSeen:  lastSeen,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

func parseBoundedIntQuery(r *http.Request, key string, def int, min int, max int) int {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	if v < min {
		return min
	}
	if v > max {
		return max
	}
	return v
}

func (s *Server) parsePageTokenWithRotation(token string) (pageTokenPayload, error) {
	var lastErr error
	for _, secret := range s.paginationVerifySecrets() {
		payload, err := parsePageToken(secret, token)
		if err == nil {
			return payload, nil
		}
		lastErr = err
	}
	return pageTokenPayload{}, lastErr
}

func parseSinceQuery(r *http.Request) (*time.Time, bool) {
	raw := strings.TrimSpace(r.URL.Query().Get("since"))
	if raw == "" {
		return nil, true
	}
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return &ts, true
	}
	if ts, err := time.Parse(time.RFC3339, raw); err == nil {
		return &ts, true
	}
	return nil, false
}

func stringPtr(v string) *string { return &v }

func optionalStringPtr(v string) *string {
	if strings.TrimSpace(v) == "" {
		return nil
	}
	return &v
}

func intPtr(v int) *int { return &v }

func boolPtr(v bool) *bool { return &v }

func (s *Server) getTenantOwner(w http.ResponseWriter, r *http.Request) {
	tenantID := strings.TrimSpace(chi.URLParam(r, "tenant"))
	if tenantID == "" {
		writeErr(w, http.StatusBadRequest, "tenant is required")
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"tenantId":   tenantID,
		"ownerShard": ownerShardForTenant(tenantID, s.cfg.ShardTotal),
		"shardIndex": s.cfg.ShardIndex,
		"shardTotal": s.cfg.ShardTotal,
		"clusterId":  s.cfg.ClusterID,
		"isOwner":    s.tenantOwned(tenantID),
	})
}

func (s *Server) getTenantSnapshot(w http.ResponseWriter, r *http.Request) {
	tenantID := strings.TrimSpace(chi.URLParam(r, "tenant"))
	if tenantID == "" {
		writeErr(w, http.StatusBadRequest, "tenant is required")
		return
	}
	if !s.tenantOwned(tenantID) && !s.cfg.AllowFailoverOverride {
		writeConflict(w, "tenant is owned by a different shard", map[string]interface{}{
			"tenantId":   tenantID,
			"ownerShard": ownerShardForTenant(tenantID, s.cfg.ShardTotal),
		})
		return
	}
	snap := s.store.ExportTenantSnapshot(tenantID)
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) replicateTenantSnapshot(w http.ResponseWriter, r *http.Request) {
	tenantID := strings.TrimSpace(chi.URLParam(r, "tenant"))
	if tenantID == "" {
		writeErr(w, http.StatusBadRequest, "tenant is required")
		return
	}
	var snap TenantSnapshot
	if !decodeJSON(w, r, &snap) {
		return
	}
	snap.TenantID = tenantID
	if err := s.store.ImportTenantSnapshot(snap); err != nil {
		writeErr(w, http.StatusBadGateway, "unable to import snapshot")
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"tenantId": tenantID, "status": "replicated"})
}

type failoverRequest struct {
	DurationSeconds int `json:"durationSeconds"`
}

func (s *Server) failoverTenant(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.AllowFailoverOverride {
		writeErr(w, http.StatusForbidden, "failover override disabled")
		return
	}
	tenantID := strings.TrimSpace(chi.URLParam(r, "tenant"))
	if tenantID == "" {
		writeErr(w, http.StatusBadRequest, "tenant is required")
		return
	}
	var req failoverRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	dur := time.Duration(req.DurationSeconds) * time.Second
	if dur <= 0 {
		dur = 10 * time.Minute
	}
	if dur > 24*time.Hour {
		dur = 24 * time.Hour
	}
	s.failoverOverride[tenantID] = time.Now().UTC().Add(dur)
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"tenantId":      tenantID,
		"overrideUntil": s.failoverOverride[tenantID],
		"status":        "active",
	})
}

func (s *Server) replayDLQ(w http.ResponseWriter, r *http.Request) {
	if s.queue == nil {
		writeErr(w, http.StatusNotImplemented, "queue backend does not support dlq replay")
		return
	}
	id := chi.URLParam(r, "id")
	if strings.TrimSpace(id) == "" {
		writeErr(w, http.StatusBadRequest, "id is required")
		return
	}
	if err := s.queue.ReplayDLQ(r.Context(), id); err != nil {
		writeErr(w, http.StatusBadGateway, "unable to replay dlq message")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"id": id, "status": "replayed"})
}

func (s *Server) discardDLQ(w http.ResponseWriter, r *http.Request) {
	if s.queue == nil {
		writeErr(w, http.StatusNotImplemented, "queue backend does not support dlq discard")
		return
	}
	id := chi.URLParam(r, "id")
	if strings.TrimSpace(id) == "" {
		writeErr(w, http.StatusBadRequest, "id is required")
		return
	}
	if err := s.queue.DiscardDLQ(r.Context(), id); err != nil {
		writeErr(w, http.StatusBadGateway, "unable to discard dlq message")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"id": id, "status": "discarded"})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, v interface{}) bool {
	defer r.Body.Close()
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json payload")
		return false
	}
	return true
}

func writeErr(w http.ResponseWriter, code int, detail string) {
	writeJSON(w, code, map[string]string{"detail": detail})
}

func writeConflict(w http.ResponseWriter, detail string, fields map[string]interface{}) {
	payload := map[string]interface{}{"detail": detail}
	for k, v := range fields {
		payload[k] = v
	}
	writeJSON(w, http.StatusConflict, payload)
}

func writeJSON(w http.ResponseWriter, code int, payload interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}

func getStringSlice(m map[string]interface{}, key string) []string {
	if m == nil {
		return []string{}
	}
	raw, ok := m[key]
	if !ok {
		return []string{}
	}
	items, ok := raw.([]interface{})
	if !ok {
		return []string{}
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func getInt(m map[string]interface{}, key string, fallback int) int {
	if m == nil {
		return fallback
	}
	if raw, ok := m[key]; ok {
		switch v := raw.(type) {
		case float64:
			return int(v)
		case int:
			return v
		}
	}
	return fallback
}

func getBool(m map[string]interface{}, key string, fallback bool) bool {
	if m == nil {
		return fallback
	}
	if raw, ok := m[key]; ok {
		switch v := raw.(type) {
		case bool:
			return v
		case string:
			return strings.EqualFold(v, "true")
		}
	}
	return fallback
}

func getString(m map[string]interface{}, key string) string {
	if m == nil {
		return ""
	}
	if raw, ok := m[key]; ok {
		if v, ok := raw.(string); ok {
			return v
		}
	}
	return ""
}

func getFloat(m map[string]interface{}, key string, fallback float64) float64 {
	if m == nil {
		return fallback
	}
	if raw, ok := m[key]; ok {
		switch v := raw.(type) {
		case float64:
			return v
		case int:
			return float64(v)
		}
	}
	return fallback
}

func defaultString(v string, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}

func defaultInt(v int, fallback int) int {
	if v == 0 {
		return fallback
	}
	return v
}

func emptyToNil(v string) interface{} {
	if v == "" {
		return nil
	}
	return v
}

func fnv32a(v string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(v))
	return h.Sum32()
}
