package orchestrator

import (
	"context"
	"fmt"
	"strings"
	"time"
)

const maxAttempts = 3

// Reconciler continuously drives runs from desired to actual state.
type Reconciler struct {
	store        *Store
	executor     *Executor
	leaderLockID int64
	shardIndex   int
	shardTotal   int
	poolCPUCap   map[string]int
	poolMemCap   map[string]int
}

func NewReconciler(store *Store, executor *Executor) *Reconciler {
	return &Reconciler{
		store:      store,
		executor:   executor,
		poolCPUCap: map[string]int{},
		poolMemCap: map[string]int{},
	}
}

func (r *Reconciler) Configure(leaderLockID int64, shardIndex, shardTotal int) {
	r.leaderLockID = leaderLockID
	r.shardIndex = shardIndex
	r.shardTotal = shardTotal
}

func (r *Reconciler) SetPoolCapacities(cpuCap map[string]int, memCap map[string]int) {
	r.poolCPUCap = map[string]int{}
	r.poolMemCap = map[string]int{}
	for k, v := range cpuCap {
		r.poolCPUCap[k] = v
	}
	for k, v := range memCap {
		r.poolMemCap[k] = v
	}
}

func (r *Reconciler) Start(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.reconcileOnce()
		}
	}
}

func (r *Reconciler) reconcileOnce() {
	_, span := withSpan(context.Background(), "reconciler.tick")
	defer span.End()
	_ = r.store.WithLeaderLock(r.leaderLockID, func() {
		r.store.WithLock(func() {
			r.autoAdjustRolloutsLocked()
		})
		scopedNames := r.store.listActiveRunNames()
		for _, scopedName := range scopedNames {
			tenantID := scopedTenant(scopedName)
			if !ownsTenant(tenantID, r.shardIndex, r.shardTotal) {
				continue
			}
			r.store.WithLock(func() {
				run, ok := r.store.getRunByScopedKeyLocked(scopedName)
				if !ok {
					return
				}
				if run.Phase == PhasePending {
					r.planRunLocked(run)
				}
				if run.Phase == PhaseWaitingApproval {
					return
				}
				r.scheduleAndExecuteLocked(run)
				_ = r.store.saveLocked()
			})
		}
	})
}

func scopedTenant(v string) string {
	parts := strings.SplitN(v, ":", 2)
	if len(parts) < 2 {
		return v
	}
	return parts[0]
}

func (r *Reconciler) planRunLocked(run *AgentRun) {
	if len(run.Tasks) > 0 {
		if setRunPhase(run, PhaseRunning) {
			r.store.appendRunEventLocked(run, 0, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
		}
		run.UpdatedAt = time.Now().UTC()
		return
	}
	r.store.addTaskLocked(run, "task-1", "Analyze goal: "+run.Goal, TaskReady)
	r.store.addTaskLocked(run, "task-2", "Prepare final action and tool call", TaskReady)
	if setRunPhase(run, PhaseRunning) {
		r.store.appendRunEventLocked(run, 0, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
	}
	run.UpdatedAt = time.Now().UTC()
}

func (r *Reconciler) scheduleAndExecuteLocked(run *AgentRun) {
	agent, _ := r.store.agentsByName[scopedKey(run.TenantID, run.AgentRef)]
	if agent != nil && agent.MaxConcurrentRuns > 0 {
		active := r.store.countActiveRunsForAgentLocked(run.TenantID, run.AgentRef, run.ID)
		if active >= agent.MaxConcurrentRuns {
			run.UpdatedAt = time.Now().UTC()
			r.store.appendRunEventLocked(run, 0, "scheduling_deferred", map[string]interface{}{
				"reason":            "agent maxConcurrentRuns reached",
				"activeRuns":        active,
				"maxConcurrentRuns": agent.MaxConcurrentRuns,
			})
			return
		}
	}
	if agent != nil && strings.TrimSpace(agent.RequiredPool) != "" && r.executor != nil && r.executor.Pool() != strings.TrimSpace(agent.RequiredPool) {
		run.UpdatedAt = time.Now().UTC()
		r.store.appendRunEventLocked(run, 0, "scheduling_deferred", map[string]interface{}{
			"reason":       "required pool not available on this executor",
			"requiredPool": agent.RequiredPool,
			"executorPool": r.executor.Pool(),
		})
		return
	}
	if agent != nil {
		pool := strings.TrimSpace(agent.RequiredPool)
		if pool == "" {
			pool = "default"
		}
		if cpuCap := r.executorPoolCPUCap(pool); cpuCap > 0 {
			usage := r.store.activeResourceUsageByPoolLocked(run.TenantID, run.ID)
			cur := usage[pool]
			nextCPU := cur.CPU + max(agent.CPURequestMilli, 100)
			if nextCPU > cpuCap {
				r.store.appendRunEventLocked(run, 0, "scheduling_deferred", map[string]interface{}{
					"reason":      "pool cpu capacity reached",
					"pool":        pool,
					"cpuUsed":     cur.CPU,
					"cpuRequired": max(agent.CPURequestMilli, 100),
					"cpuCap":      cpuCap,
				})
				run.UpdatedAt = time.Now().UTC()
				return
			}
		}
		if memCap := r.executorPoolMemoryCap(pool); memCap > 0 {
			usage := r.store.activeResourceUsageByPoolLocked(run.TenantID, run.ID)
			cur := usage[pool]
			nextMem := cur.Memory + max(agent.MemoryRequestMB, 128)
			if nextMem > memCap {
				r.store.appendRunEventLocked(run, 0, "scheduling_deferred", map[string]interface{}{
					"reason":      "pool memory capacity reached",
					"pool":        pool,
					"memoryUsed":  cur.Memory,
					"memoryReqMb": max(agent.MemoryRequestMB, 128),
					"memoryCapMb": memCap,
				})
				run.UpdatedAt = time.Now().UTC()
				return
			}
		}
	}

	var task *Task
	for _, t := range run.Tasks {
		if t.Status == TaskReady || t.Status == TaskRunning {
			task = t
			break
		}
	}
	if task == nil {
		failed := false
		for _, t := range run.Tasks {
			if t.Status == TaskFailed {
				failed = true
				break
			}
		}
		if failed {
			if setRunPhase(run, PhaseFailed) {
				r.store.appendRunEventLocked(run, 0, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
			}
		} else {
			if setRunPhase(run, PhaseSucceeded) {
				r.store.appendRunEventLocked(run, 0, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
			}
		}
		run.UpdatedAt = time.Now().UTC()
		return
	}

	if task.Status == TaskReady {
		if !setTaskStatus(task, TaskRunning) {
			return
		}
		r.store.appendRunEventLocked(run, task.ID, "task_transition", map[string]interface{}{"status": task.Status, "version": task.Version})
		task.Attempts++
		run.CurrentTask = task.Key
		run.UpdatedAt = time.Now().UTC()
	}

	r.store.appendCheckpoint(run.ID, task.ID, "before_policy", map[string]interface{}{
		"task":    task.Key,
		"attempt": task.Attempts,
	})

	var policy *GuardrailPolicy
	if agent, ok := r.store.agentsByName[scopedKey(run.TenantID, run.AgentRef)]; ok && agent.GuardrailPolicyRef != "" {
		policy = r.store.guardrailsByName[scopedKey(run.TenantID, agent.GuardrailPolicyRef)]
	}
	d := evaluateTaskPolicy(task, run, policy)
	r.store.createPolicyAuditLocked(run, task, d.Action, d.Reason, hashString(task.Prompt), "system")

	if d.Action == "require_approval" {
		if !setTaskStatus(task, TaskWaitingApproval) {
			return
		}
		task.RequiresApproval = true
		task.BlockedAction = "external_send"
		if !setRunPhase(run, PhaseWaitingApproval) {
			return
		}
		r.store.appendRunEventLocked(run, task.ID, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
		r.store.appendCheckpoint(run.ID, task.ID, "awaiting_approval", map[string]interface{}{"reason": d.Reason})
		run.UpdatedAt = time.Now().UTC()
		return
	}

	if d.Action == "deny" {
		if !setTaskStatus(task, TaskFailed) {
			return
		}
		if !setRunPhase(run, PhaseFailed) {
			return
		}
		r.store.appendRunEventLocked(run, task.ID, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
		run.FailureReason = d.Reason
		if run.FailureReason == "" {
			run.FailureReason = "Denied by policy"
		}
		r.store.appendCheckpoint(run.ID, task.ID, "policy_denied", map[string]interface{}{"reason": run.FailureReason})
		r.store.markDLQLocked(run.ID, run.FailureReason)
		run.UpdatedAt = time.Now().UTC()
		return
	}

	if task.Attempts > maxAttempts {
		if !setTaskStatus(task, TaskFailed) {
			return
		}
		if !setRunPhase(run, PhaseFailed) {
			return
		}
		r.store.appendRunEventLocked(run, task.ID, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
		run.FailureReason = fmt.Sprintf("Task %s exceeded max attempts", task.Key)
		r.store.markDLQLocked(run.ID, run.FailureReason)
		run.UpdatedAt = time.Now().UTC()
		return
	}

	if r.executor != nil {
		if ok := r.executor.Enqueue(executionJob{scopedRunKey: scopedKey(run.TenantID, run.Name), taskID: task.ID}); !ok {
			_ = setTaskStatus(task, TaskFailed)
			_ = setRunPhase(run, PhaseFailed)
			r.store.appendRunEventLocked(run, task.ID, "run_transition", map[string]interface{}{"phase": run.Phase, "version": run.Version})
			run.FailureReason = "execution queue is full"
			r.store.markDLQLocked(run.ID, run.FailureReason)
		}
		run.UpdatedAt = time.Now().UTC()
	}
}

func (r *Reconciler) executorPoolCPUCap(pool string) int {
	return r.poolCPUCap[pool]
}

func (r *Reconciler) executorPoolMemoryCap(pool string) int {
	return r.poolMemCap[pool]
}

func (r *Reconciler) autoAdjustRolloutsLocked() {
	for _, agent := range r.store.agentsByName {
		if strings.ToLower(strings.TrimSpace(agent.RolloutMode)) != "canary" {
			continue
		}
		if strings.TrimSpace(agent.CanaryRef) == "" || agent.CanaryWeight <= 0 || agent.CanaryWeight >= 100 {
			continue
		}
		samplesNeeded := agent.MinRolloutSamples
		if samplesNeeded <= 0 {
			samplesNeeded = 10
		}
		thr := agent.FailureThreshold
		if thr <= 0 {
			thr = 0.2
		}
		step := agent.PromoteStepPercent
		if step <= 0 {
			step = 10
		}
		samples, failures := r.store.rolloutOutcomesLocked(agent.TenantID, agent.Name, agent.CanaryRef, 30*time.Minute)
		if samples < samplesNeeded {
			continue
		}
		rate := float64(failures) / float64(samples)
		if agent.AutoRollback && rate > thr {
			agent.CanaryWeight = max(0, agent.CanaryWeight-step)
			r.store.appendRunEventLocked(&AgentRun{ID: 0, TenantID: agent.TenantID}, 0, "rollout_adjusted", map[string]interface{}{
				"agent":        agent.Name,
				"mode":         "canary",
				"action":       "rollback",
				"failureRate":  rate,
				"newWeight":    agent.CanaryWeight,
				"sampleCount":  samples,
				"failureCount": failures,
			})
			continue
		}
		if agent.AutoPromote && rate <= thr/2 {
			agent.CanaryWeight = min(100, agent.CanaryWeight+step)
			if agent.CanaryWeight == 100 {
				agent.RolloutMode = "bluegreen"
				agent.ActiveRef = agent.CanaryRef
			}
			r.store.appendRunEventLocked(&AgentRun{ID: 0, TenantID: agent.TenantID}, 0, "rollout_adjusted", map[string]interface{}{
				"agent":        agent.Name,
				"mode":         "canary",
				"action":       "promote",
				"failureRate":  rate,
				"newWeight":    agent.CanaryWeight,
				"sampleCount":  samples,
				"failureCount": failures,
			})
		}
	}
	_ = r.store.saveLocked()
}
