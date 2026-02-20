package orchestrator

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mchenetz/ao/internal/pluginruntime"
)

func TestExecutorUsesExternalPluginRuntime(t *testing.T) {
	pluginSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/execute" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var req pluginruntime.ExecuteRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		resp := pluginruntime.ExecuteResponse{
			Output: "plugin-output-for-" + req.ToolName,
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer pluginSrv.Close()

	store, err := NewStore(filepath.Join(t.TempDir(), "store.json"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	if err := store.CreateTool(&Tool{
		TenantID:   "t",
		Name:       "email-send",
		Runtime:    "plugin-runtime",
		AuthRef:    "bearer:test",
		TimeoutMS:  5000,
		Idempotent: true,
	}); err != nil {
		t.Fatalf("create tool: %v", err)
	}
	if err := store.CreateAgent(&Agent{
		TenantID:        "t",
		Name:            "a",
		InstructionsRef: "s3://a",
		Tools:           []string{"email-send"},
	}); err != nil {
		t.Fatalf("create agent: %v", err)
	}
	if err := store.CreateRun(&AgentRun{
		TenantID: "t",
		Name:     "r",
		AgentRef: "a",
		Goal:     "send email",
		Phase:    PhasePending,
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}

	queue := NewInMemoryQueue(32)
	ex := NewExecutor(store, queue)
	ex.SetPluginRuntime(pluginruntime.NewClient(pluginSrv.URL, "", 3*time.Second))
	rec := NewReconciler(store, ex)
	rec.SetPoolCapacities(map[string]int{}, map[string]int{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ex.Start(ctx, 1)

	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		rec.reconcileOnce()
		run, ok := store.GetRun("t", "r")
		if ok && run.Phase == PhaseSucceeded {
			found := false
			for _, task := range run.Tasks {
				if task.Output != "" && strings.Contains(task.Output, "plugin-output-for-email-send") {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("run succeeded but plugin output not found in tasks")
			}
			return
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for plugin-runtime run success")
}
