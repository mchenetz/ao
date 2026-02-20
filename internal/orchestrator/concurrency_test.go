package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestConcurrentApprovalsVersionGuard(t *testing.T) {
	store, err := NewStore("")
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := NewInMemoryQueue(64)
	srv := NewServer(store, queue, Config{DefaultTenant: "test"})
	exec := NewExecutor(store, queue)
	rec := NewReconciler(store, exec)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exec.Start(ctx, 1)
	go rec.Start(ctx)

	ts := httptest.NewServer(srv.Router())
	defer ts.Close()

	headers := map[string]string{"X-Tenant-ID": "test"}
	mustPost(t, ts.URL+"/guardrail-policies", headers, map[string]interface{}{"name": "p", "rules": []map[string]interface{}{}}, http.StatusOK)
	mustPost(t, ts.URL+"/agents", headers, map[string]interface{}{"name": "a", "instructionsRef": "s3://x", "tools": []string{"email-send"}, "guardrailPolicyRef": "p"}, http.StatusOK)
	mustPost(t, ts.URL+"/agent-runs", headers, map[string]interface{}{"name": "r", "agentRef": "a", "goal": "send email", "constraints": map[string]interface{}{"requireApprovalFor": []string{"external_send"}}}, http.StatusOK)
	waitForPhase(t, ts.URL+"/agent-runs/r", headers, "WaitingApproval", 3*time.Second)

	run := mustGet(t, ts.URL+"/agent-runs/r", headers, http.StatusOK)
	tasks, _ := run["tasks"].([]interface{})
	t1, _ := tasks[0].(map[string]interface{})
	rv := int(run["version"].(float64))
	tv := int(t1["version"].(float64))

	body := map[string]interface{}{"decision": "approved", "expectedRunVersion": rv, "expectedTaskVersion": tv}
	payload, _ := json.Marshal(body)

	var wg sync.WaitGroup
	results := make(chan int, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, ts.URL+"/agent-runs/r/approvals", bytes.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Tenant-ID", "test")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				results <- 0
				return
			}
			results <- resp.StatusCode
			_ = resp.Body.Close()
		}()
	}
	wg.Wait()
	close(results)

	hits := map[int]int{}
	for code := range results {
		hits[code]++
	}
	if hits[http.StatusOK] != 1 || hits[http.StatusConflict] != 1 {
		t.Fatalf("expected one success and one conflict, got %#v", hits)
	}
}

func TestCancelRetryRace(t *testing.T) {
	store, _ := NewStore("")
	queue := NewInMemoryQueue(64)
	srv := NewServer(store, queue, Config{DefaultTenant: "race"})
	exec := NewExecutor(store, queue)
	rec := NewReconciler(store, exec)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	exec.Start(ctx, 1)
	go rec.Start(ctx)
	ts := httptest.NewServer(srv.Router())
	defer ts.Close()

	headers := map[string]string{"X-Tenant-ID": "race"}
	mustPost(t, ts.URL+"/guardrail-policies", headers, map[string]interface{}{"name": "p", "rules": []map[string]interface{}{}}, http.StatusOK)
	mustPost(t, ts.URL+"/agents", headers, map[string]interface{}{"name": "a", "instructionsRef": "s3://x", "tools": []string{"email-send"}, "guardrailPolicyRef": "p"}, http.StatusOK)
	mustPost(t, ts.URL+"/agent-runs", headers, map[string]interface{}{"name": "r2", "agentRef": "a", "goal": "timeout"}, http.StatusOK)
	time.Sleep(1200 * time.Millisecond)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = mustPostRaw(t, ts.URL+"/agent-runs/r2/cancel", headers, []byte(`{}`), http.StatusOK)
	}()
	go func() {
		defer wg.Done()
		_ = mustPostRaw(t, ts.URL+"/agent-runs/r2/retry-task", headers, []byte(`{"taskKey":"task-1"}`), http.StatusConflict)
	}()
	wg.Wait()
}
