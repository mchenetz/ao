package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRunApprovalFlow(t *testing.T) {
	tempDir := t.TempDir()
	store, err := NewStore(filepath.Join(tempDir, "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := NewInMemoryQueue(64)
	server := NewServer(store, queue, Config{DefaultTenant: "test", RateLimitRPS: 500, RateLimitBurst: 500})
	executor := NewExecutor(store, queue)
	reconciler := NewReconciler(store, executor)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor.Start(ctx, 2)
	go reconciler.Start(ctx)

	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	h := map[string]string{"X-Tenant-ID": "test"}

	mustPost(t, ts.URL+"/guardrail-policies", h, map[string]interface{}{
		"name":  "standard",
		"rules": []map[string]interface{}{{"expr": "tool == 'email-send'", "action": "require_approval"}},
	}, http.StatusOK)

	mustPost(t, ts.URL+"/agents", h, map[string]interface{}{
		"name":               "support-agent",
		"modelPolicy":        map[string]interface{}{"preferredModels": []string{"gpt-5"}},
		"instructionsRef":    "s3://agent.md",
		"tools":              []string{"email-send"},
		"guardrailPolicyRef": "standard",
	}, http.StatusOK)

	mustPost(t, ts.URL+"/agent-runs", h, map[string]interface{}{
		"name":        "run-001",
		"agentRef":    "support-agent",
		"goal":        "Send customer update",
		"constraints": map[string]interface{}{"requireApprovalFor": []string{"external_send"}},
	}, http.StatusOK)

	waitForPhase(t, ts.URL+"/agent-runs/run-001", h, "WaitingApproval", 3*time.Second)

	mustPost(t, ts.URL+"/agent-runs/run-001/approvals", h, map[string]interface{}{
		"decision": "approved",
		"actor":    "tester",
	}, http.StatusOK)

	waitForPhase(t, ts.URL+"/agent-runs/run-001", h, "Succeeded", 3*time.Second)

	if _, err := os.Stat(filepath.Join(tempDir, "store.json")); err != nil {
		t.Fatalf("expected store snapshot to exist: %v", err)
	}
}

func TestApprovalVersionConflicts(t *testing.T) {
	tempDir := t.TempDir()
	store, err := NewStore(filepath.Join(tempDir, "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := NewInMemoryQueue(64)
	server := NewServer(store, queue, Config{DefaultTenant: "test", RateLimitRPS: 500, RateLimitBurst: 500})
	executor := NewExecutor(store, queue)
	reconciler := NewReconciler(store, executor)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor.Start(ctx, 2)
	go reconciler.Start(ctx)

	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	h := map[string]string{"X-Tenant-ID": "test"}

	mustPost(t, ts.URL+"/guardrail-policies", h, map[string]interface{}{
		"name":  "standard",
		"rules": []map[string]interface{}{{"expr": "tool == 'email-send'", "action": "require_approval"}},
	}, http.StatusOK)
	mustPost(t, ts.URL+"/agents", h, map[string]interface{}{
		"name":               "support-agent",
		"modelPolicy":        map[string]interface{}{"preferredModels": []string{"gpt-5"}},
		"instructionsRef":    "s3://agent.md",
		"tools":              []string{"email-send"},
		"guardrailPolicyRef": "standard",
	}, http.StatusOK)
	mustPost(t, ts.URL+"/agent-runs", h, map[string]interface{}{
		"name":        "run-conflict",
		"agentRef":    "support-agent",
		"goal":        "Send customer update",
		"constraints": map[string]interface{}{"requireApprovalFor": []string{"external_send"}},
	}, http.StatusOK)
	waitForPhase(t, ts.URL+"/agent-runs/run-conflict", h, "WaitingApproval", 3*time.Second)

	run := mustGetRun(t, ts.URL+"/agent-runs/run-conflict", h)
	runVersion := int(run["version"].(float64))
	tasks := run["tasks"].([]interface{})
	taskVersion := int(tasks[0].(map[string]interface{})["version"].(float64))

	resp := mustPostResponse(t, ts.URL+"/agent-runs/run-conflict/approvals", h, map[string]interface{}{
		"decision":            "approved",
		"expectedRunVersion":  runVersion + 1,
		"expectedTaskVersion": taskVersion,
	}, http.StatusConflict)
	if resp["entity"] != "run" {
		t.Fatalf("expected run conflict entity, got %#v", resp)
	}

	resp = mustPostResponse(t, ts.URL+"/agent-runs/run-conflict/approvals", h, map[string]interface{}{
		"decision":            "approved",
		"expectedRunVersion":  runVersion,
		"expectedTaskVersion": taskVersion + 1,
	}, http.StatusConflict)
	if resp["entity"] != "task" {
		t.Fatalf("expected task conflict entity, got %#v", resp)
	}
}

func TestCancelVersionConflict(t *testing.T) {
	tempDir := t.TempDir()
	store, err := NewStore(filepath.Join(tempDir, "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := NewInMemoryQueue(64)
	server := NewServer(store, queue, Config{DefaultTenant: "test", RateLimitRPS: 500, RateLimitBurst: 500})
	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	h := map[string]string{"X-Tenant-ID": "test"}
	mustPost(t, ts.URL+"/agents", h, map[string]interface{}{
		"name":            "agent-a",
		"instructionsRef": "s3://agent.md",
		"tools":           []string{"safe-read"},
	}, http.StatusOK)
	mustPost(t, ts.URL+"/agent-runs", h, map[string]interface{}{
		"name":     "run-cancel-conflict",
		"agentRef": "agent-a",
		"goal":     "Summarize",
	}, http.StatusOK)

	resp := mustRequestJSON(t, http.MethodPost, ts.URL+"/agent-runs/run-cancel-conflict/cancel?expectedVersion=999", h, nil, http.StatusConflict)
	if resp["entity"] != "run" {
		t.Fatalf("expected run conflict entity, got %#v", resp)
	}

	run := mustGetRun(t, ts.URL+"/agent-runs/run-cancel-conflict", h)
	if run["phase"] == string(PhaseCancelled) {
		t.Fatalf("run unexpectedly cancelled after version conflict")
	}
}

func TestDLQReplayAndDiscardEndpoints(t *testing.T) {
	tempDir := t.TempDir()
	store, err := NewStore(filepath.Join(tempDir, "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := newStubDLQQueue()
	queue.messages["dlq-1"] = QueueDLQMessage{ID: "dlq-1", Payload: map[string]interface{}{"run": "a"}, Retries: 2}
	queue.messages["dlq-2"] = QueueDLQMessage{ID: "dlq-2", Payload: map[string]interface{}{"run": "b"}, Retries: 1}

	server := NewServer(store, queue, Config{DefaultTenant: "test", RateLimitRPS: 500, RateLimitBurst: 500})
	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	h := map[string]string{"X-Tenant-ID": "test"}
	list := mustRequestArrayJSON(t, http.MethodGet, ts.URL+"/queue/dlq", h, nil, http.StatusOK)
	if len(list) != 2 {
		t.Fatalf("expected 2 dlq entries, got %d", len(list))
	}

	mustRequestJSON(t, http.MethodPost, ts.URL+"/queue/dlq/dlq-1/replay", h, nil, http.StatusOK)
	if !queue.replayed["dlq-1"] {
		t.Fatalf("expected dlq-1 to be replayed")
	}

	mustRequestJSON(t, http.MethodPost, ts.URL+"/queue/dlq/dlq-2/discard", h, nil, http.StatusOK)
	if !queue.discarded["dlq-2"] {
		t.Fatalf("expected dlq-2 to be discarded")
	}
}

func TestRunEventsPaginationAndSince(t *testing.T) {
	tempDir := t.TempDir()
	store, err := NewStore(filepath.Join(tempDir, "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := NewInMemoryQueue(64)
	server := NewServer(store, queue, Config{DefaultTenant: "test", RateLimitRPS: 500, RateLimitBurst: 500})
	executor := NewExecutor(store, queue)
	reconciler := NewReconciler(store, executor)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor.Start(ctx, 2)
	go reconciler.Start(ctx)

	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	h := map[string]string{"X-Tenant-ID": "test"}
	mustPost(t, ts.URL+"/guardrail-policies", h, map[string]interface{}{
		"name":  "standard",
		"rules": []map[string]interface{}{{"expr": "tool == 'email-send'", "action": "require_approval"}},
	}, http.StatusOK)
	mustPost(t, ts.URL+"/agents", h, map[string]interface{}{
		"name":               "support-agent",
		"modelPolicy":        map[string]interface{}{"preferredModels": []string{"gpt-5"}},
		"instructionsRef":    "s3://agent.md",
		"tools":              []string{"email-send"},
		"guardrailPolicyRef": "standard",
	}, http.StatusOK)
	mustPost(t, ts.URL+"/agent-runs", h, map[string]interface{}{
		"name":        "run-events",
		"agentRef":    "support-agent",
		"goal":        "Send customer update",
		"constraints": map[string]interface{}{"requireApprovalFor": []string{"external_send"}},
	}, http.StatusOK)
	waitForPhase(t, ts.URL+"/agent-runs/run-events", h, "WaitingApproval", 3*time.Second)
	mustPost(t, ts.URL+"/agent-runs/run-events/approvals", h, map[string]interface{}{"decision": "approved"}, http.StatusOK)
	waitForPhase(t, ts.URL+"/agent-runs/run-events", h, "Succeeded", 3*time.Second)

	page1 := mustRequestArrayJSON(t, http.MethodGet, ts.URL+"/agent-runs/run-events/events?limit=2", h, nil, http.StatusOK)
	if len(page1) != 2 {
		t.Fatalf("expected first page size 2, got %d", len(page1))
	}
	id1 := int(page1[0]["id"].(float64))
	id2 := int(page1[1]["id"].(float64))
	if id2 <= id1 {
		t.Fatalf("expected ascending ids, got %d then %d", id1, id2)
	}

	page2 := mustRequestArrayJSON(t, http.MethodGet, ts.URL+"/agent-runs/run-events/events?limit=20&cursor="+strconv.Itoa(id2), h, nil, http.StatusOK)
	if len(page2) == 0 {
		t.Fatalf("expected additional events after cursor")
	}
	firstPage2ID := int(page2[0]["id"].(float64))
	if firstPage2ID <= id2 {
		t.Fatalf("expected page2 ids to be greater than cursor; cursor=%d first=%d", id2, firstPage2ID)
	}

	sinceRaw, ok := page1[1]["createdAt"].(string)
	if !ok || strings.TrimSpace(sinceRaw) == "" {
		t.Fatalf("expected createdAt string on event: %#v", page1[1])
	}
	sinceFiltered := mustRequestArrayJSON(t, http.MethodGet, ts.URL+"/agent-runs/run-events/events?since="+sinceRaw, h, nil, http.StatusOK)
	if len(sinceFiltered) == 0 {
		t.Fatalf("expected events for since filter")
	}
}

func TestDLQListFilters(t *testing.T) {
	tempDir := t.TempDir()
	store, err := NewStore(filepath.Join(tempDir, "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := newStubDLQQueue()
	now := time.Now().UTC()
	queue.messages["dlq-003"] = QueueDLQMessage{ID: "dlq-003", Payload: map[string]interface{}{"run": "c"}, Retries: 3, LastSeen: now.Add(-1 * time.Minute).Format(time.RFC3339Nano)}
	queue.messages["dlq-002"] = QueueDLQMessage{ID: "dlq-002", Payload: map[string]interface{}{"run": "b"}, Retries: 2, LastSeen: now.Add(-10 * time.Minute).Format(time.RFC3339Nano)}
	queue.messages["dlq-001"] = QueueDLQMessage{ID: "dlq-001", Payload: map[string]interface{}{"run": "a"}, Retries: 1, LastSeen: now.Add(-30 * time.Minute).Format(time.RFC3339Nano)}

	server := NewServer(store, queue, Config{DefaultTenant: "test", RateLimitRPS: 500, RateLimitBurst: 500})
	ts := httptest.NewServer(server.Router())
	defer ts.Close()
	h := map[string]string{"X-Tenant-ID": "test"}

	limited := mustRequestArrayJSON(t, http.MethodGet, ts.URL+"/queue/dlq?limit=2", h, nil, http.StatusOK)
	if len(limited) != 2 {
		t.Fatalf("expected limit=2 result length, got %d", len(limited))
	}
	if limited[0]["id"] == limited[1]["id"] {
		t.Fatalf("expected unique ids in limited page")
	}

	cursorPage := mustRequestArrayJSON(t, http.MethodGet, ts.URL+"/queue/dlq?cursor=dlq-002", h, nil, http.StatusOK)
	for _, item := range cursorPage {
		if id, _ := item["id"].(string); id >= "dlq-002" {
			t.Fatalf("cursor filter returned id %s >= cursor", id)
		}
	}

	since := now.Add(-5 * time.Minute).Format(time.RFC3339Nano)
	sincePage := mustRequestArrayJSON(t, http.MethodGet, ts.URL+"/queue/dlq?since="+since, h, nil, http.StatusOK)
	if len(sincePage) != 1 {
		t.Fatalf("expected only freshest dlq entry for since filter, got %d", len(sincePage))
	}
}

func TestRunEventsPageTokenFlowAndTamper(t *testing.T) {
	tempDir := t.TempDir()
	store, err := NewStore(filepath.Join(tempDir, "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := NewInMemoryQueue(64)
	server := NewServer(store, queue, Config{DefaultTenant: "test", RateLimitRPS: 500, RateLimitBurst: 500})
	executor := NewExecutor(store, queue)
	reconciler := NewReconciler(store, executor)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor.Start(ctx, 2)
	go reconciler.Start(ctx)

	ts := httptest.NewServer(server.Router())
	defer ts.Close()
	h := map[string]string{"X-Tenant-ID": "test"}

	mustPost(t, ts.URL+"/guardrail-policies", h, map[string]interface{}{
		"name":  "standard",
		"rules": []map[string]interface{}{{"expr": "tool == 'email-send'", "action": "require_approval"}},
	}, http.StatusOK)
	mustPost(t, ts.URL+"/agents", h, map[string]interface{}{
		"name":               "support-agent",
		"modelPolicy":        map[string]interface{}{"preferredModels": []string{"gpt-5"}},
		"instructionsRef":    "s3://agent.md",
		"tools":              []string{"email-send"},
		"guardrailPolicyRef": "standard",
	}, http.StatusOK)
	mustPost(t, ts.URL+"/agent-runs", h, map[string]interface{}{
		"name":        "run-events-token",
		"agentRef":    "support-agent",
		"goal":        "Send customer update",
		"constraints": map[string]interface{}{"requireApprovalFor": []string{"external_send"}},
	}, http.StatusOK)
	waitForPhase(t, ts.URL+"/agent-runs/run-events-token", h, "WaitingApproval", 3*time.Second)
	mustPost(t, ts.URL+"/agent-runs/run-events-token/approvals", h, map[string]interface{}{"decision": "approved"}, http.StatusOK)
	waitForPhase(t, ts.URL+"/agent-runs/run-events-token", h, "Succeeded", 3*time.Second)

	page1, headers1 := mustRequestArrayJSONWithHeaders(t, http.MethodGet, ts.URL+"/agent-runs/run-events-token/events?limit=2", h, nil, http.StatusOK)
	if len(page1) != 2 {
		t.Fatalf("expected first page 2 events, got %d", len(page1))
	}
	token := headers1.Get("X-Next-Page-Token")
	if strings.TrimSpace(token) == "" {
		t.Fatalf("expected next page token header")
	}

	page2 := mustRequestArrayJSON(t, http.MethodGet, ts.URL+"/agent-runs/run-events-token/events?pageToken="+token, h, nil, http.StatusOK)
	if len(page2) == 0 {
		t.Fatalf("expected second page from pageToken")
	}

	_ = mustRequestJSON(t, http.MethodGet, ts.URL+"/agent-runs/run-events-token/events?pageToken="+token+"tamper", h, nil, http.StatusBadRequest)

	expired, err := buildPageToken(server.paginationSecret(), pageTokenPayload{
		Kind:      "run-events",
		TenantID:  "test",
		RunName:   "run-events-token",
		Cursor:    "0",
		ExpiresAt: time.Now().UTC().Add(-1 * time.Minute).Unix(),
	})
	if err != nil {
		t.Fatalf("build expired token: %v", err)
	}
	_ = mustRequestJSON(t, http.MethodGet, ts.URL+"/agent-runs/run-events-token/events?pageToken="+expired, h, nil, http.StatusBadRequest)
}

func TestDLQPageTokenFlow(t *testing.T) {
	tempDir := t.TempDir()
	store, err := NewStore(filepath.Join(tempDir, "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := newStubDLQQueue()
	now := time.Now().UTC()
	queue.messages["dlq-003"] = QueueDLQMessage{ID: "dlq-003", Payload: map[string]interface{}{"run": "c"}, Retries: 3, LastSeen: now.Add(-1 * time.Minute).Format(time.RFC3339Nano)}
	queue.messages["dlq-002"] = QueueDLQMessage{ID: "dlq-002", Payload: map[string]interface{}{"run": "b"}, Retries: 2, LastSeen: now.Add(-2 * time.Minute).Format(time.RFC3339Nano)}
	queue.messages["dlq-001"] = QueueDLQMessage{ID: "dlq-001", Payload: map[string]interface{}{"run": "a"}, Retries: 1, LastSeen: now.Add(-3 * time.Minute).Format(time.RFC3339Nano)}

	server := NewServer(store, queue, Config{DefaultTenant: "test", RateLimitRPS: 500, RateLimitBurst: 500})
	ts := httptest.NewServer(server.Router())
	defer ts.Close()
	h := map[string]string{"X-Tenant-ID": "test"}

	page1, headers1 := mustRequestArrayJSONWithHeaders(t, http.MethodGet, ts.URL+"/queue/dlq?limit=2", h, nil, http.StatusOK)
	if len(page1) != 2 {
		t.Fatalf("expected first dlq page size 2, got %d", len(page1))
	}
	token := headers1.Get("X-Next-Page-Token")
	if strings.TrimSpace(token) == "" {
		t.Fatalf("expected dlq next page token header")
	}
	page2 := mustRequestArrayJSON(t, http.MethodGet, ts.URL+"/queue/dlq?pageToken="+token, h, nil, http.StatusOK)
	if len(page2) == 0 {
		t.Fatalf("expected non-empty second dlq page")
	}
	page1Seen := map[string]bool{}
	for _, item := range page1 {
		if id, _ := item["id"].(string); id != "" {
			page1Seen[id] = true
		}
	}
	for _, item := range page2 {
		if id, _ := item["id"].(string); page1Seen[id] {
			t.Fatalf("expected no overlap between dlq pages, found duplicate id %s", id)
		}
	}
}

func TestDLQEndpointRedisOutageReturnsBadGateway(t *testing.T) {
	tempDir := t.TempDir()
	store, err := NewStore(filepath.Join(tempDir, "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	redisAddr := ln.Addr().String()
	_ = ln.Close()
	queue := NewRedisQueue(redisAddr, "", "orchestrator:test:jobs:outage", 0)
	server := NewServer(store, queue, Config{DefaultTenant: "test", RateLimitRPS: 500, RateLimitBurst: 500})
	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	h := map[string]string{"X-Tenant-ID": "test"}
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/queue/dlq?limit=10", nil)
	for k, v := range h {
		req.Header.Set(k, v)
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("request failed unexpectedly: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 for redis outage, got %d", resp.StatusCode)
	}
}

func waitForPhase(t *testing.T, url string, headers map[string]string, phase string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		payload := mustRequestJSON(t, http.MethodGet, url, headers, nil, http.StatusOK)
		if p, ok := payload["phase"].(string); ok && p == phase {
			return
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for phase %s", phase)
}

func mustPost(t *testing.T, url string, headers map[string]string, body map[string]interface{}, expected int) {
	t.Helper()
	_ = mustRequestJSON(t, http.MethodPost, url, headers, body, expected)
}

func mustPostResponse(t *testing.T, url string, headers map[string]string, body map[string]interface{}, expected int) map[string]interface{} {
	t.Helper()
	return mustRequestJSON(t, http.MethodPost, url, headers, body, expected)
}

func mustGetRun(t *testing.T, url string, headers map[string]string) map[string]interface{} {
	t.Helper()
	return mustRequestJSON(t, http.MethodGet, url, headers, nil, http.StatusOK)
}

func mustRequestJSON(t *testing.T, method, url string, headers map[string]string, body map[string]interface{}, expected int) map[string]interface{} {
	t.Helper()
	var reqBody *bytes.Reader
	if body != nil {
		data, _ := json.Marshal(body)
		reqBody = bytes.NewReader(data)
	} else {
		reqBody = bytes.NewReader(nil)
	}
	req, _ := http.NewRequest(method, url, reqBody)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != expected {
		var payload map[string]interface{}
		_ = json.NewDecoder(resp.Body).Decode(&payload)
		t.Fatalf("unexpected status %d for %s %s: %#v", resp.StatusCode, method, url, payload)
	}
	if expected == http.StatusNoContent {
		return map[string]interface{}{}
	}
	var payload map[string]interface{}
	_ = json.NewDecoder(resp.Body).Decode(&payload)
	if payload == nil {
		payload = map[string]interface{}{}
	}
	return payload
}

func mustRequestArrayJSON(t *testing.T, method, url string, headers map[string]string, body map[string]interface{}, expected int) []map[string]interface{} {
	t.Helper()
	out, _ := mustRequestArrayJSONWithHeaders(t, method, url, headers, body, expected)
	return out
}

func mustRequestArrayJSONWithHeaders(t *testing.T, method, url string, headers map[string]string, body map[string]interface{}, expected int) ([]map[string]interface{}, http.Header) {
	t.Helper()
	var reqBody *bytes.Reader
	if body != nil {
		data, _ := json.Marshal(body)
		reqBody = bytes.NewReader(data)
	} else {
		reqBody = bytes.NewReader(nil)
	}
	req, _ := http.NewRequest(method, url, reqBody)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != expected {
		t.Fatalf("unexpected status %d for %s %s", resp.StatusCode, method, url)
	}
	respHeaders := resp.Header.Clone()
	raw, _ := io.ReadAll(resp.Body)
	var payload []map[string]interface{}
	_ = json.Unmarshal(raw, &payload)
	return payload, respHeaders
}

type stubDLQQueue struct {
	mu        sync.Mutex
	messages  map[string]QueueDLQMessage
	replayed  map[string]bool
	discarded map[string]bool
}

func newStubDLQQueue() *stubDLQQueue {
	return &stubDLQQueue{
		messages:  map[string]QueueDLQMessage{},
		replayed:  map[string]bool{},
		discarded: map[string]bool{},
	}
}

func (q *stubDLQQueue) Enqueue(job executionJob) bool {
	_ = job
	return true
}

func (q *stubDLQQueue) Consume(ctx context.Context) (queuedJob, bool) {
	<-ctx.Done()
	return queuedJob{}, false
}

func (q *stubDLQQueue) Complete(ctx context.Context, msg queuedJob, success bool, retry bool) {
	_ = ctx
	_ = msg
	_ = success
	_ = retry
}

func (q *stubDLQQueue) ListDLQ(ctx context.Context, limit int64, cursor string, since *time.Time) ([]QueueDLQMessage, error) {
	_ = ctx
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]QueueDLQMessage, 0, len(q.messages))
	count := int64(0)
	keys := make([]string, 0, len(q.messages))
	for id := range q.messages {
		keys = append(keys, id)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(keys)))
	for _, id := range keys {
		m := q.messages[id]
		if cursor != "" && m.ID >= cursor {
			continue
		}
		if since != nil && strings.TrimSpace(m.LastSeen) != "" {
			lastSeen, err := time.Parse(time.RFC3339Nano, m.LastSeen)
			if err == nil && lastSeen.Before(*since) {
				continue
			}
		}
		if limit > 0 && count >= limit {
			break
		}
		out = append(out, m)
		count++
	}
	return out, nil
}

func (q *stubDLQQueue) ReplayDLQ(ctx context.Context, id string) error {
	_ = ctx
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.messages[id]; ok {
		q.replayed[id] = true
		delete(q.messages, id)
	}
	return nil
}

func (q *stubDLQQueue) DiscardDLQ(ctx context.Context, id string) error {
	_ = ctx
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.messages[id]; ok {
		q.discarded[id] = true
		delete(q.messages, id)
	}
	return nil
}
