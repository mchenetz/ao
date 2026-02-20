package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
)

func TestOpenAPIContract_RunEventsResponse(t *testing.T) {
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

	mustPost(t, ts.URL+"/agents", h, map[string]interface{}{
		"name":            "agent-a",
		"instructionsRef": "s3://agent.md",
		"tools":           []string{"safe-read"},
	}, http.StatusOK)
	mustPost(t, ts.URL+"/agent-runs", h, map[string]interface{}{
		"name":     "run-contract-events",
		"agentRef": "agent-a",
		"goal":     "Summarize",
	}, http.StatusOK)
	waitForPhase(t, ts.URL+"/agent-runs/run-contract-events", h, "Succeeded", 3*time.Second)

	body := mustRawResponseBody(t, http.MethodGet, ts.URL+"/agent-runs/run-contract-events/events?limit=5", h, nil, http.StatusOK)
	validateBodyAgainstSchema(t, "/agent-runs/{name}/events", http.MethodGet, body)
}

func TestOpenAPIContract_DLQResponse(t *testing.T) {
	tempDir := t.TempDir()
	store, err := NewStore(filepath.Join(tempDir, "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := newStubDLQQueue()
	now := time.Now().UTC()
	queue.messages["dlq-1"] = QueueDLQMessage{ID: "dlq-1", Payload: map[string]interface{}{"run": "a"}, Retries: 2, LastSeen: now.Format(time.RFC3339Nano)}
	server := NewServer(store, queue, Config{DefaultTenant: "test", RateLimitRPS: 500, RateLimitBurst: 500})
	ts := httptest.NewServer(server.Router())
	defer ts.Close()

	body := mustRawResponseBody(t, http.MethodGet, ts.URL+"/queue/dlq?limit=10", map[string]string{"X-Tenant-ID": "test"}, nil, http.StatusOK)
	validateBodyAgainstSchema(t, "/queue/dlq", http.MethodGet, body)
}

func validateBodyAgainstSchema(t *testing.T, path string, method string, body []byte) {
	t.Helper()
	doc := loadOpenAPIDoc(t)
	pathItem := doc.Paths.Find(path)
	if pathItem == nil {
		t.Fatalf("path not found in openapi: %s", path)
	}
	var op *openapi3.Operation
	switch method {
	case http.MethodGet:
		op = pathItem.Get
	case http.MethodPost:
		op = pathItem.Post
	default:
		t.Fatalf("unsupported method for contract validation: %s", method)
	}
	if op == nil {
		t.Fatalf("operation missing in openapi for %s %s", method, path)
	}
	resp := op.Responses.Status(http.StatusOK)
	if resp == nil || resp.Value == nil {
		t.Fatalf("200 response missing in openapi for %s %s", method, path)
	}
	mt := resp.Value.Content.Get("application/json")
	if mt == nil || mt.Schema == nil || mt.Schema.Value == nil {
		t.Fatalf("json schema missing in openapi for %s %s", method, path)
	}
	var payload interface{}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if err := mt.Schema.Value.VisitJSON(payload); err != nil {
		t.Fatalf("openapi schema validation failed for %s %s: %v", method, path, err)
	}
}

func loadOpenAPIDoc(t *testing.T) *openapi3.T {
	t.Helper()
	candidates := []string{
		filepath.Join("..", "..", "openapi.yaml"),
		"openapi.yaml",
	}
	var existing string
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			existing = c
			break
		}
	}
	if existing == "" {
		t.Fatalf("openapi.yaml not found in expected locations")
	}
	loader := openapi3.NewLoader()
	doc, err := loader.LoadFromFile(existing)
	if err != nil {
		t.Fatalf("load openapi: %v", err)
	}
	if err := doc.Validate(context.Background()); err != nil {
		t.Fatalf("validate openapi: %v", err)
	}
	return doc
}

func mustRawResponseBody(t *testing.T, method, url string, headers map[string]string, body map[string]interface{}, expected int) []byte {
	t.Helper()
	var reqBody []byte
	if body != nil {
		reqBody, _ = json.Marshal(body)
	}
	req, _ := http.NewRequest(method, url, bytesReader(reqBody))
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
	raw, _ := io.ReadAll(resp.Body)
	return raw
}

func bytesReader(v []byte) *bytes.Reader {
	if len(v) == 0 {
		return bytes.NewReader(nil)
	}
	return bytes.NewReader(v)
}
