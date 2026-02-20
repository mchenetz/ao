package orchestrator

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestListEndpointsLoadSLO(t *testing.T) {
	tempDir := t.TempDir()
	store, err := NewStore(filepath.Join(tempDir, "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	queue := newStubDLQQueue()
	now := time.Now().UTC()
	for i := 0; i < 400; i++ {
		id := "dlq-" + leftPad(i, 4)
		queue.messages[id] = QueueDLQMessage{
			ID:       id,
			Payload:  map[string]interface{}{"run": id},
			Retries:  i % 5,
			LastSeen: now.Add(time.Duration(-i) * time.Second).Format(time.RFC3339Nano),
		}
	}
	server := NewServer(store, queue, Config{DefaultTenant: "test", RateLimitRPS: 10000, RateLimitBurst: 10000})
	executor := NewExecutor(store, NewInMemoryQueue(256))
	reconciler := NewReconciler(store, executor)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	executor.Start(ctx, 4)
	go reconciler.Start(ctx)

	ts := httptest.NewServer(server.Router())
	defer ts.Close()
	h := map[string]string{"X-Tenant-ID": "test"}

	mustPost(t, ts.URL+"/agents", h, map[string]interface{}{
		"name":            "agent-load",
		"instructionsRef": "s3://agent.md",
		"tools":           []string{"safe-read"},
	}, http.StatusOK)
	mustPost(t, ts.URL+"/agent-runs", h, map[string]interface{}{
		"name":     "run-load",
		"agentRef": "agent-load",
		"goal":     "Load test goal",
	}, http.StatusOK)
	waitForPhase(t, ts.URL+"/agent-runs/run-load", h, "Succeeded", 3*time.Second)

	eventsResult := runLoadScenario(t, ts.URL+"/agent-runs/run-load/events?limit=50", h, 20, 20)
	dlqResult := runLoadScenario(t, ts.URL+"/queue/dlq?limit=50", h, 20, 20)

	const maxErrorRate = 0.01
	const maxP95 = 250 * time.Millisecond

	if eventsResult.errorRate > maxErrorRate {
		t.Fatalf("events endpoint error rate %.4f exceeds %.4f", eventsResult.errorRate, maxErrorRate)
	}
	if dlqResult.errorRate > maxErrorRate {
		t.Fatalf("dlq endpoint error rate %.4f exceeds %.4f", dlqResult.errorRate, maxErrorRate)
	}
	if eventsResult.p95 > maxP95 {
		t.Fatalf("events endpoint p95 %s exceeds %s", eventsResult.p95, maxP95)
	}
	if dlqResult.p95 > maxP95 {
		t.Fatalf("dlq endpoint p95 %s exceeds %s", dlqResult.p95, maxP95)
	}
}

type loadResult struct {
	p95       time.Duration
	errorRate float64
}

func runLoadScenario(t *testing.T, url string, headers map[string]string, workers int, requestsPerWorker int) loadResult {
	t.Helper()
	durations := make([]time.Duration, 0, workers*requestsPerWorker)
	errors := 0
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < requestsPerWorker; j++ {
				start := time.Now()
				req, _ := http.NewRequest(http.MethodGet, url, nil)
				for k, v := range headers {
					req.Header.Set(k, v)
				}
				resp, err := http.DefaultClient.Do(req)
				elapsed := time.Since(start)
				mu.Lock()
				durations = append(durations, elapsed)
				if err != nil || resp.StatusCode != http.StatusOK {
					errors++
				}
				mu.Unlock()
				if resp != nil && resp.Body != nil {
					_ = resp.Body.Close()
				}
			}
		}()
	}
	wg.Wait()
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	if len(durations) == 0 {
		return loadResult{}
	}
	p95Idx := int(float64(len(durations)-1) * 0.95)
	return loadResult{
		p95:       durations[p95Idx],
		errorRate: float64(errors) / float64(len(durations)),
	}
}

func leftPad(v, width int) string {
	s := strconv.Itoa(v)
	if len(s) >= width {
		return s
	}
	prefix := make([]byte, width-len(s))
	for i := range prefix {
		prefix[i] = '0'
	}
	return string(prefix) + s
}
