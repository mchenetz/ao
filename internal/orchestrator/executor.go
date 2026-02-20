package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/mchenetz/ao/internal/pluginruntime"
)

type executionJob struct {
	scopedRunKey string
	taskID       int
}

type Executor struct {
	store *Store
	queue JobQueue

	pool          string
	pluginRuntime *pluginruntime.Client

	mu                 sync.Mutex
	consecutiveFailure map[string]int
	breakerOpenUntil   map[string]time.Time
}

func NewExecutor(store *Store, queue JobQueue) *Executor {
	if queue == nil {
		queue = NewInMemoryQueue(256)
	}
	return &Executor{
		store:              store,
		queue:              queue,
		pool:               "default",
		consecutiveFailure: map[string]int{},
		breakerOpenUntil:   map[string]time.Time{},
	}
}

func (e *Executor) SetPluginRuntime(client *pluginruntime.Client) {
	e.pluginRuntime = client
}

func (e *Executor) SetPool(pool string) {
	if strings.TrimSpace(pool) == "" {
		e.pool = "default"
		return
	}
	e.pool = strings.TrimSpace(pool)
}

func (e *Executor) Pool() string {
	return e.pool
}

func (e *Executor) Enqueue(job executionJob) bool {
	return e.queue.Enqueue(job)
}

func (e *Executor) Start(ctx context.Context, workers int) {
	if workers <= 0 {
		workers = 2
	}
	for i := 0; i < workers; i++ {
		go e.runWorker(ctx, fmt.Sprintf("%s-worker-%d", e.pool, i+1))
	}
}

func (e *Executor) runWorker(ctx context.Context, workerID string) {
	for {
		msg, ok := e.queue.Consume(ctx)
		if !ok {
			return
		}
		if msg.Job.scopedRunKey == "" {
			continue
		}
		retry, lastErr := e.processJob(workerID, msg.Job)
		msg.LastError = lastErr
		e.queue.Complete(ctx, msg, !retry, retry)
	}
}

func (e *Executor) processJob(workerID string, job executionJob) (bool, string) {
	_, span := withSpan(context.Background(), "executor.process")
	defer span.End()
	retryJob := false
	lastErr := ""
	e.store.WithLock(func() {
		run, ok := e.store.getRunByScopedKeyLocked(job.scopedRunKey)
		if !ok {
			return
		}
		if run.Phase == PhaseCancelled {
			if run.CancelEffectiveAt == nil {
				now := time.Now().UTC()
				run.CancelEffectiveAt = &now
			}
			return
		}
		task, ok := e.store.getTaskByIDLocked(run, job.taskID)
		if !ok {
			return
		}
		// CAS-style claim in case the task was queued before status changed.
		if task.Status == TaskReady {
			if !setTaskStatus(task, TaskRunning) {
				return
			}
			task.Attempts++
			e.store.appendRunEventLocked(run, task.ID, "task_transition", map[string]interface{}{"status": task.Status, "version": task.Version})
		} else if task.Status != TaskRunning {
			return
		}

		if task.OpID == "" {
			task.OpID = fmt.Sprintf("run%d-task%d-%d", run.ID, task.ID, time.Now().UnixNano())
		}
		agent, ok := e.store.agentsByName[scopedKey(run.TenantID, run.AgentRef)]
		if ok && strings.TrimSpace(agent.RequiredPool) != "" && agent.RequiredPool != e.pool {
			lastErr = "task requires worker pool " + agent.RequiredPool
			if setTaskStatus(task, TaskReady) {
				e.store.appendRunEventLocked(run, task.ID, "task_transition", map[string]interface{}{"status": task.Status, "version": task.Version})
			}
			run.UpdatedAt = time.Now().UTC()
			retryJob = true
			_ = e.store.saveLocked()
			return
		}
		task.WorkerID = workerID
		toolName := inferTool(strings.ToLower(task.Prompt))

		if !e.allowTool(toolName) {
			task.Output = fmt.Sprintf("tool %s circuit breaker open", toolName)
			lastErr = task.Output
			if setTaskStatus(task, TaskReady) {
				e.store.appendRunEventLocked(run, task.ID, "task_transition", map[string]interface{}{"status": task.Status, "version": task.Version})
				run.UpdatedAt = time.Now().UTC()
			}
			retryJob = true
			_ = e.store.saveLocked()
			return
		}

		var toolDef *Tool
		if t, ok := e.store.toolsByName[scopedKey(run.TenantID, toolName)]; ok {
			cp := *t
			toolDef = &cp
		}
		output, err := e.executeToolWithResilience(run.TenantID, task.ID, toolName, task.OpID, task.Prompt, toolDef)
		if run.Phase == PhaseCancelled {
			task.Output = "run cancelled during execution"
			lastErr = task.Output
			_ = setTaskStatus(task, TaskFailed)
			e.store.appendRunEventLocked(run, task.ID, "task_transition", map[string]interface{}{"status": task.Status, "version": task.Version})
			if run.CancelEffectiveAt == nil {
				now := time.Now().UTC()
				run.CancelEffectiveAt = &now
			}
			run.UpdatedAt = time.Now().UTC()
			_ = e.store.saveLocked()
			return
		}
		if err != nil {
			e.recordFailure(toolName)
			task.Output = err.Error()
			lastErr = task.Output
			if isRetryable(err) && task.Attempts < maxAttempts {
				_ = setTaskStatus(task, TaskReady)
				e.store.appendRunEventLocked(run, task.ID, "task_transition", map[string]interface{}{"status": task.Status, "version": task.Version})
				retryJob = true
			} else {
				_ = setTaskStatus(task, TaskFailed)
				e.store.appendRunEventLocked(run, task.ID, "task_transition", map[string]interface{}{"status": task.Status, "version": task.Version})
				_ = setRunPhase(run, PhaseFailed)
				e.store.appendRunEventLocked(run, task.ID, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
				run.FailureReason = err.Error()
				e.store.markDLQLocked(run.ID, run.FailureReason)
			}
			e.store.appendCheckpoint(run.ID, task.ID, "tool_error", map[string]interface{}{"error": err.Error()})
			run.UpdatedAt = time.Now().UTC()
			_ = e.store.saveLocked()
			return
		}

		e.recordSuccess(toolName)
		task.Output = output
		if !setTaskStatus(task, TaskSucceeded) {
			return
		}
		e.store.appendRunEventLocked(run, task.ID, "task_transition", map[string]interface{}{"status": task.Status, "version": task.Version})
		run.CostUSD += 0.05
		e.store.appendCheckpoint(run.ID, task.ID, "after_tool", map[string]interface{}{"op_id": task.OpID, "output": output})
		run.UpdatedAt = time.Now().UTC()
		_ = e.store.saveLocked()
	})
	return retryJob, lastErr
}

func (e *Executor) executeToolWithResilience(tenantID string, taskID int, toolName, opID, prompt string, toolDef *Tool) (string, error) {
	if toolDef != nil && strings.EqualFold(strings.TrimSpace(toolDef.Runtime), "plugin-runtime") {
		if e.pluginRuntime == nil {
			return "", errors.New("non-retryable tool failure: plugin runtime not configured")
		}
		timeoutMS := toolDef.TimeoutMS
		if timeoutMS <= 0 {
			timeoutMS = 15000
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeoutMS)*time.Millisecond)
		defer cancel()
		resp, err := e.pluginRuntime.Execute(ctx, pluginruntime.ExecuteRequest{
			TenantID:  tenantID,
			ToolName:  toolName,
			OpID:      opID,
			Prompt:    prompt,
			TimeoutMS: timeoutMS,
			AuthRef:   toolDef.AuthRef,
			Endpoint:  toolDef.Endpoint,
		})
		if err != nil {
			if resp.Retryable {
				return "", fmt.Errorf("retryable plugin runtime error: %w", err)
			}
			return "", fmt.Errorf("non-retryable tool failure: %w", err)
		}
		if strings.TrimSpace(resp.Output) == "" {
			return "", errors.New("non-retryable tool failure: empty output from plugin runtime")
		}
		// persist idempotent tool output through store call tracking
		output := e.store.executeToolLocked(taskID, toolName, opID, resp.Output)
		return output, nil
	}

	lower := strings.ToLower(prompt)
	if strings.Contains(lower, "fail-tool") {
		return "", errors.New("non-retryable tool failure")
	}
	if strings.Contains(lower, "timeout") || strings.Contains(lower, "retry") {
		return "", errors.New("retryable tool timeout")
	}
	output := e.store.executeToolLocked(taskID, toolName, opID, prompt)
	return output, nil
}

func isRetryable(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), "retryable") || strings.Contains(strings.ToLower(err.Error()), "timeout")
}

func (e *Executor) allowTool(tool string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	until, ok := e.breakerOpenUntil[tool]
	if !ok {
		return true
	}
	if time.Now().After(until) {
		delete(e.breakerOpenUntil, tool)
		return true
	}
	return false
}

func (e *Executor) recordFailure(tool string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.consecutiveFailure[tool]++
	if e.consecutiveFailure[tool] >= 3 {
		e.breakerOpenUntil[tool] = time.Now().Add(30 * time.Second)
		e.consecutiveFailure[tool] = 0
	}
}

func (e *Executor) recordSuccess(tool string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.consecutiveFailure[tool] = 0
	delete(e.breakerOpenUntil, tool)
}
