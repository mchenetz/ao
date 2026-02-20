package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func TestPostgresRedisFlow(t *testing.T) {
	dsn := os.Getenv("POSTGRES_TEST_DSN")
	redisAddr := os.Getenv("REDIS_TEST_ADDR")
	if dsn == "" || redisAddr == "" {
		t.Skip("POSTGRES_TEST_DSN and REDIS_TEST_ADDR are required")
	}

	store, err := NewStore(dsn)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := NewRedisQueue(redisAddr, "", "orchestrator:test:jobs", 0)
	executor := NewExecutor(store, queue)
	server := NewServer(store, queue, Config{DefaultTenant: "itest", RateLimitRPS: 500, RateLimitBurst: 500})
	reconciler := NewReconciler(store, executor)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor.Start(ctx, 2)
	go reconciler.Start(ctx)

	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	headers := map[string]string{"X-Tenant-ID": "itest"}
	mustPost(t, ts.URL+"/guardrail-policies", headers, map[string]interface{}{"name": "p", "rules": []map[string]interface{}{}}, http.StatusOK)
	mustPost(t, ts.URL+"/agents", headers, map[string]interface{}{"name": "a", "instructionsRef": "s3://x", "tools": []string{"email-send"}, "guardrailPolicyRef": "p"}, http.StatusOK)
	mustPost(t, ts.URL+"/agent-runs", headers, map[string]interface{}{"name": "r", "agentRef": "a", "goal": "do work"}, http.StatusOK)

	waitForPhase(t, ts.URL+"/agent-runs/r", headers, "Succeeded", 5*time.Second)
}

func TestLeaderLockContentionPostgres(t *testing.T) {
	dsn := os.Getenv("POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_TEST_DSN is required")
	}
	store, err := NewStore(dsn)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	var firstRan atomic.Bool
	started := make(chan struct{})
	done := make(chan struct{})

	go func() {
		ok := store.WithLeaderLock(9201, func() {
			firstRan.Store(true)
			close(started)
			time.Sleep(400 * time.Millisecond)
		})
		if !ok {
			t.Errorf("first lock acquisition should succeed")
		}
		close(done)
	}()
	<-started
	ok2 := store.WithLeaderLock(9201, func() {})
	if ok2 {
		t.Fatalf("expected second concurrent lock attempt to fail")
	}
	<-done
	if !firstRan.Load() {
		t.Fatalf("expected first lock holder to run critical section")
	}
}

func TestShardedMultiServerPostgresRedisFlow(t *testing.T) {
	dsn := os.Getenv("POSTGRES_TEST_DSN")
	redisAddr := os.Getenv("REDIS_TEST_ADDR")
	if dsn == "" || redisAddr == "" {
		t.Skip("POSTGRES_TEST_DSN and REDIS_TEST_ADDR are required")
	}

	store0, err := NewStore(dsn)
	if err != nil {
		t.Fatalf("new store0: %v", err)
	}
	store1, err := NewStore(dsn)
	if err != nil {
		t.Fatalf("new store1: %v", err)
	}
	queue0 := NewRedisQueue(redisAddr, "", "orchestrator:test:jobs:shard0", 0)
	queue1 := NewRedisQueue(redisAddr, "", "orchestrator:test:jobs:shard1", 0)
	executor0 := NewExecutor(store0, queue0)
	executor0.SetPool("default")
	executor1 := NewExecutor(store1, queue1)
	executor1.SetPool("default")
	reconciler0 := NewReconciler(store0, executor0)
	reconciler1 := NewReconciler(store1, executor1)
	reconciler0.Configure(9300, 0, 2)
	reconciler1.Configure(9301, 1, 2)

	srv0 := NewServer(store0, queue0, Config{DefaultTenant: "itest", RateLimitRPS: 500, RateLimitBurst: 500, ShardIndex: 0, ShardTotal: 2, ClusterID: "c0"})
	srv1 := NewServer(store1, queue1, Config{DefaultTenant: "itest", RateLimitRPS: 500, RateLimitBurst: 500, ShardIndex: 1, ShardTotal: 2, ClusterID: "c0"})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor0.Start(ctx, 2)
	executor1.Start(ctx, 2)
	go reconciler0.Start(ctx)
	go reconciler1.Start(ctx)

	ts0 := httptest.NewServer(srv0.Router())
	defer ts0.Close()
	ts1 := httptest.NewServer(srv1.Router())
	defer ts1.Close()

	tenant0 := pickTenantForShard(0, 2)
	tenant1 := pickTenantForShard(1, 2)
	h0 := map[string]string{"X-Tenant-ID": tenant0}
	h1 := map[string]string{"X-Tenant-ID": tenant1}

	mustPost(t, ts0.URL+"/agents", h0, map[string]interface{}{"name": "a0", "instructionsRef": "s3://x", "tools": []string{"email-send"}}, http.StatusOK)
	mustPost(t, ts1.URL+"/agents", h1, map[string]interface{}{"name": "a1", "instructionsRef": "s3://x", "tools": []string{"email-send"}}, http.StatusOK)
	// Cross-shard mutation should be rejected.
	_ = mustPostRaw(t, ts0.URL+"/agents", h1, mustJSON(map[string]interface{}{"name": "x", "instructionsRef": "s3://x", "tools": []string{"email-send"}}), http.StatusConflict)

	mustPost(t, ts0.URL+"/agent-runs", h0, map[string]interface{}{"name": "r0", "agentRef": "a0", "goal": "do work"}, http.StatusOK)
	mustPost(t, ts1.URL+"/agent-runs", h1, map[string]interface{}{"name": "r1", "agentRef": "a1", "goal": "do work"}, http.StatusOK)

	waitForPhase(t, ts0.URL+"/agent-runs/r0", h0, "Succeeded", 6*time.Second)
	waitForPhase(t, ts1.URL+"/agent-runs/r1", h1, "Succeeded", 6*time.Second)
}

func pickTenantForShard(want, total int) string {
	for i := 0; i < 2000; i++ {
		candidate := "tenant-shard-" + strconv.Itoa(i)
		if ownerShardForTenant(candidate, total) == want {
			return candidate
		}
	}
	return "tenant-fallback"
}

func mustJSON(v interface{}) []byte {
	data, _ := json.Marshal(v)
	return data
}

func mustGet(t *testing.T, url string, headers map[string]string, expected int) map[string]interface{} {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("get %s: %v", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != expected {
		t.Fatalf("unexpected status %d", resp.StatusCode)
	}
	payload := map[string]interface{}{}
	_ = json.NewDecoder(resp.Body).Decode(&payload)
	return payload
}

func mustPostRaw(t *testing.T, url string, headers map[string]string, body []byte, expected int) map[string]interface{} {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post %s: %v", url, err)
	}
	defer resp.Body.Close()
	payload := map[string]interface{}{}
	_ = json.NewDecoder(resp.Body).Decode(&payload)
	if resp.StatusCode != expected {
		t.Fatalf("unexpected status %d for %s: %#v", resp.StatusCode, url, payload)
	}
	return payload
}
