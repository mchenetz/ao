package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestAdmissionWebhookDeniesMutation(t *testing.T) {
	webhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"allowed": false, "reason": "blocked by admission"})
	}))
	defer webhook.Close()

	store, err := NewStore(filepath.Join(t.TempDir(), "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	server := NewServer(store, NewInMemoryQueue(32), Config{
		DefaultTenant:       "test",
		RateLimitRPS:        500,
		RateLimitBurst:      500,
		AdmissionWebhookURL: webhook.URL,
	})
	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	body, _ := json.Marshal(map[string]interface{}{
		"name":            "agent-a",
		"instructionsRef": "s3://agent.md",
		"tools":           []string{"safe-read"},
	})
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/agents", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", "test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 from admission deny, got %d", resp.StatusCode)
	}
}

func TestShardOwnershipBlocksNonOwnerMutations(t *testing.T) {
	store, err := NewStore(filepath.Join(t.TempDir(), "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	server := NewServer(store, NewInMemoryQueue(32), Config{
		DefaultTenant: "owner-tenant",
		RateLimitRPS:  500, RateLimitBurst: 500,
		ShardIndex: 0, ShardTotal: 2,
		ClusterID: "cluster-0",
	})
	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	tenant := "tenant-nonowner"
	if ownerShardForTenant(tenant, 2) == 0 {
		tenant = "tenant-nonowner-2"
		if ownerShardForTenant(tenant, 2) == 0 {
			t.Fatalf("failed to find non-owner test tenant")
		}
	}

	body, _ := json.Marshal(map[string]interface{}{
		"name":            "agent-a",
		"instructionsRef": "s3://agent.md",
		"tools":           []string{"safe-read"},
	})
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/agents", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", tenant)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 for non-owner shard, got %d", resp.StatusCode)
	}
}

func TestCanaryRolloutResolvesAgentRef(t *testing.T) {
	store, err := NewStore(filepath.Join(t.TempDir(), "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	server := NewServer(store, NewInMemoryQueue(32), Config{DefaultTenant: "test", RateLimitRPS: 500, RateLimitBurst: 500})
	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	h := map[string]string{"X-Tenant-ID": "test"}
	mustPost(t, ts.URL+"/agents", h, map[string]interface{}{
		"name":            "base-agent",
		"instructionsRef": "s3://base.md",
		"tools":           []string{"safe-read"},
	}, http.StatusOK)
	mustPost(t, ts.URL+"/agents", h, map[string]interface{}{
		"name":            "canary-agent",
		"instructionsRef": "s3://canary.md",
		"tools":           []string{"safe-read"},
	}, http.StatusOK)
	mustPost(t, ts.URL+"/agents/base-agent/rollout", h, map[string]interface{}{
		"mode":         "canary",
		"canaryRef":    "canary-agent",
		"canaryWeight": 100,
	}, http.StatusOK)

	resp := mustPostResponse(t, ts.URL+"/agent-runs", h, map[string]interface{}{
		"name":     "rollout-run",
		"agentRef": "base-agent",
		"goal":     "test rollout",
	}, http.StatusOK)
	if resp["agentRef"] != "canary-agent" {
		t.Fatalf("expected canary resolution, got %#v", resp)
	}
}

func TestAdmissionWebhookTimeoutReturnsBadGateway(t *testing.T) {
	webhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(250 * time.Millisecond)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"allowed": true})
	}))
	defer webhook.Close()

	store, err := NewStore(filepath.Join(t.TempDir(), "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	server := NewServer(store, NewInMemoryQueue(32), Config{
		DefaultTenant:       "test",
		RateLimitRPS:        500,
		RateLimitBurst:      500,
		AdmissionWebhookURL: webhook.URL,
		AdmissionTimeout:    50 * time.Millisecond,
	})
	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	body, _ := json.Marshal(map[string]interface{}{
		"name":            "agent-a",
		"instructionsRef": "s3://agent.md",
		"tools":           []string{"safe-read"},
	})
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/agents", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", "test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 for webhook timeout, got %d", resp.StatusCode)
	}
}

func TestAdmissionWebhookDownReturnsBadGateway(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	store, err := NewStore(filepath.Join(t.TempDir(), "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	server := NewServer(store, NewInMemoryQueue(32), Config{
		DefaultTenant:       "test",
		RateLimitRPS:        500,
		RateLimitBurst:      500,
		AdmissionWebhookURL: "http://" + addr + "/admit",
		AdmissionTimeout:    100 * time.Millisecond,
	})
	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	body, _ := json.Marshal(map[string]interface{}{
		"name":            "agent-a",
		"instructionsRef": "s3://agent.md",
		"tools":           []string{"safe-read"},
	})
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/agents", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", "test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 for webhook down, got %d", resp.StatusCode)
	}
}

func TestFederationSnapshotReplicationAndFailoverOverride(t *testing.T) {
	storeSrc, err := NewStore(filepath.Join(t.TempDir(), "src.json"))
	if err != nil {
		t.Fatalf("new store src: %v", err)
	}
	storeDst, err := NewStore(filepath.Join(t.TempDir(), "dst.json"))
	if err != nil {
		t.Fatalf("new store dst: %v", err)
	}
	src := NewServer(storeSrc, NewInMemoryQueue(32), Config{DefaultTenant: "t0", RateLimitRPS: 500, RateLimitBurst: 500, ShardIndex: 0, ShardTotal: 2, AllowFailoverOverride: true})
	dst := NewServer(storeDst, NewInMemoryQueue(32), Config{DefaultTenant: "t0", RateLimitRPS: 500, RateLimitBurst: 500, ShardIndex: 1, ShardTotal: 2, AllowFailoverOverride: true})
	tsSrc := httptest.NewServer(src.Router())
	defer tsSrc.Close()
	tsDst := httptest.NewServer(dst.Router())
	defer tsDst.Close()

	tenant := pickTenantForShard(0, 2)
	h := map[string]string{"X-Tenant-ID": tenant}
	mustPost(t, tsSrc.URL+"/agents", h, map[string]interface{}{"name": "a", "instructionsRef": "s3://a.md", "tools": []string{"safe-read"}}, http.StatusOK)

	snap := mustRequestJSON(t, http.MethodGet, tsSrc.URL+"/federation/tenants/"+tenant+"/snapshot", map[string]string{"X-Tenant-ID": tenant}, nil, http.StatusOK)
	mustRequestJSON(t, http.MethodPost, tsDst.URL+"/federation/tenants/"+tenant+"/replicate", map[string]string{"X-Tenant-ID": tenant, "Content-Type": "application/json"}, snap, http.StatusOK)
	if _, ok := storeDst.GetAgent(tenant, "a"); !ok {
		t.Fatalf("expected replicated agent in destination store")
	}

	_ = mustRequestJSON(t, http.MethodPost, tsDst.URL+"/federation/tenants/"+tenant+"/failover", map[string]string{"X-Tenant-ID": tenant}, map[string]interface{}{"durationSeconds": 60}, http.StatusOK)
	mustPost(t, tsDst.URL+"/agents", h, map[string]interface{}{"name": "a2", "instructionsRef": "s3://a2.md", "tools": []string{"safe-read"}}, http.StatusOK)
}

func TestAutoRolloutPromotion(t *testing.T) {
	store, err := NewStore(filepath.Join(t.TempDir(), "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	if err := store.CreateAgent(&Agent{
		TenantID:           "t",
		Name:               "base",
		InstructionsRef:    "s3://base",
		Tools:              []string{"safe-read"},
		RolloutMode:        "canary",
		CanaryRef:          "canary",
		CanaryWeight:       10,
		AutoPromote:        true,
		AutoRollback:       true,
		PromoteStepPercent: 20,
		MinRolloutSamples:  1,
		FailureThreshold:   0.5,
	}); err != nil {
		t.Fatalf("create base: %v", err)
	}
	if err := store.CreateAgent(&Agent{
		TenantID:        "t",
		Name:            "canary",
		InstructionsRef: "s3://canary",
		Tools:           []string{"safe-read"},
	}); err != nil {
		t.Fatalf("create canary: %v", err)
	}
	_ = store.CreateRun(&AgentRun{
		TenantID:          "t",
		Name:              "r1",
		RequestedAgentRef: "base",
		AgentRef:          "canary",
		Goal:              "g",
		Phase:             PhaseSucceeded,
	})

	r := NewReconciler(store, NewExecutor(store, NewInMemoryQueue(8)))
	store.WithLock(func() {
		r.autoAdjustRolloutsLocked()
	})
	agent, ok := store.GetAgent("t", "base")
	if !ok {
		t.Fatalf("missing base agent")
	}
	if agent.CanaryWeight <= 10 {
		t.Fatalf("expected canary auto promotion, weight=%d", agent.CanaryWeight)
	}
}

func TestResourceAwareSchedulingDefersWhenPoolCapacityExceeded(t *testing.T) {
	store, err := NewStore(filepath.Join(t.TempDir(), "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := NewInMemoryQueue(64)
	executor := NewExecutor(store, queue)
	executor.SetPool("default")
	reconciler := NewReconciler(store, executor)
	reconciler.SetPoolCapacities(map[string]int{"default": 200}, map[string]int{"default": 512})

	if err := store.CreateAgent(&Agent{
		TenantID:        "t",
		Name:            "a",
		InstructionsRef: "s3://a",
		Tools:           []string{"safe-read"},
		CPURequestMilli: 500,
	}); err != nil {
		t.Fatalf("create agent: %v", err)
	}
	if err := store.CreateRun(&AgentRun{
		TenantID: "t", Name: "r", AgentRef: "a", Goal: "g", Phase: PhasePending,
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor.Start(ctx, 1)
	store.WithLock(func() {
		run, _ := store.findRunLocked("t", "r")
		reconciler.planRunLocked(run)
		reconciler.scheduleAndExecuteLocked(run)
	})
	run, _ := store.GetRun("t", "r")
	if run.Phase == PhaseSucceeded {
		t.Fatalf("expected deferred scheduling due to pool cpu cap")
	}
}
