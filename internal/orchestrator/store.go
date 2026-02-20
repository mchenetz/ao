package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrExists   = errors.New("resource already exists")
	ErrNotFound = errors.New("resource not found")
)

type Store struct {
	mu sync.RWMutex

	snapshotPath string
	pgPool       *pgxpool.Pool

	agentsByName      map[string]*Agent
	toolsByName       map[string]*Tool
	guardrailsByName  map[string]*GuardrailPolicy
	memoryByName      map[string]*MemoryPolicy
	runsByName        map[string]*AgentRun
	runsByID          map[int]*AgentRun
	approvals         []*Approval
	policyAudits      []*PolicyAudit
	runEvents         []*RunEvent
	checkpoints       []*Checkpoint
	deadLetters       map[int]*DeadLetter
	toolCallsByOpID   map[string]*ToolCall
	nextRunID         int
	nextTaskID        int
	nextApprovalID    int
	nextPolicyAuditID int
	nextRunEventID    int
}

type storeSnapshot struct {
	Agents            []*Agent           `json:"agents"`
	Tools             []*Tool            `json:"tools"`
	Guardrails        []*GuardrailPolicy `json:"guardrails"`
	MemoryPolicies    []*MemoryPolicy    `json:"memoryPolicies"`
	Runs              []*AgentRun        `json:"runs"`
	Approvals         []*Approval        `json:"approvals"`
	PolicyAudits      []*PolicyAudit     `json:"policyAudits"`
	RunEvents         []*RunEvent        `json:"runEvents"`
	Checkpoints       []*Checkpoint      `json:"checkpoints"`
	DeadLetters       []*DeadLetter      `json:"deadLetters"`
	ToolCalls         []*ToolCall        `json:"toolCalls"`
	NextRunID         int                `json:"nextRunId"`
	NextTaskID        int                `json:"nextTaskId"`
	NextApprovalID    int                `json:"nextApprovalId"`
	NextPolicyAuditID int                `json:"nextPolicyAuditId"`
	NextRunEventID    int                `json:"nextRunEventId"`
}

type TenantSnapshot struct {
	TenantID       string             `json:"tenantId"`
	ExportedAt     time.Time          `json:"exportedAt"`
	Agents         []*Agent           `json:"agents"`
	Tools          []*Tool            `json:"tools"`
	Guardrails     []*GuardrailPolicy `json:"guardrails"`
	MemoryPolicies []*MemoryPolicy    `json:"memoryPolicies"`
	Runs           []*AgentRun        `json:"runs"`
}

func NewStore(snapshotPath string) (*Store, error) {
	s := &Store{
		snapshotPath:      snapshotPath,
		agentsByName:      map[string]*Agent{},
		toolsByName:       map[string]*Tool{},
		guardrailsByName:  map[string]*GuardrailPolicy{},
		memoryByName:      map[string]*MemoryPolicy{},
		runsByName:        map[string]*AgentRun{},
		runsByID:          map[int]*AgentRun{},
		deadLetters:       map[int]*DeadLetter{},
		toolCallsByOpID:   map[string]*ToolCall{},
		nextRunID:         1,
		nextTaskID:        1,
		nextApprovalID:    1,
		nextPolicyAuditID: 1,
		nextRunEventID:    1,
	}
	if snapshotPath == "" {
		return s, nil
	}
	if strings.HasPrefix(snapshotPath, "postgres://") || strings.HasPrefix(snapshotPath, "postgresql://") {
		pool, err := pgxpool.New(context.Background(), snapshotPath)
		if err != nil {
			return nil, fmt.Errorf("postgres connect: %w", err)
		}
		s.pgPool = pool
		if err := s.ensureSchema(context.Background()); err != nil {
			return nil, err
		}
	}
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
}

func scopedKey(tenantID, name string) string {
	return tenantID + ":" + name
}

func (s *Store) WithLock(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn()
}

func (s *Store) WithLeaderLock(lockID int64, fn func()) bool {
	if lockID == 0 || s.pgPool == nil {
		fn()
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	tx, err := s.pgPool.Begin(ctx)
	if err != nil {
		return false
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var acquired bool
	if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock($1)", lockID).Scan(&acquired); err != nil || !acquired {
		return false
	}
	fn()
	_ = tx.Commit(ctx)
	return true
}

func copyTask(t *Task) *Task {
	cp := *t
	return &cp
}

func copyRun(r *AgentRun) *AgentRun {
	cp := *r
	cp.Tasks = make([]*Task, 0, len(r.Tasks))
	for _, t := range r.Tasks {
		cp.Tasks = append(cp.Tasks, copyTask(t))
	}
	return &cp
}

func (s *Store) load() error {
	if s.pgPool != nil {
		return s.loadFromPostgres()
	}
	if _, err := os.Stat(s.snapshotPath); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	data, err := os.ReadFile(s.snapshotPath)
	if err != nil {
		return fmt.Errorf("read snapshot: %w", err)
	}
	var snap storeSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("decode snapshot: %w", err)
	}

	for _, a := range snap.Agents {
		s.agentsByName[scopedKey(a.TenantID, a.Name)] = a
	}
	for _, t := range snap.Tools {
		s.toolsByName[scopedKey(t.TenantID, t.Name)] = t
	}
	for _, g := range snap.Guardrails {
		s.guardrailsByName[scopedKey(g.TenantID, g.Name)] = g
	}
	for _, m := range snap.MemoryPolicies {
		s.memoryByName[scopedKey(m.TenantID, m.Name)] = m
	}
	for _, r := range snap.Runs {
		s.runsByName[scopedKey(r.TenantID, r.Name)] = r
		s.runsByID[r.ID] = r
	}
	s.approvals = snap.Approvals
	s.policyAudits = snap.PolicyAudits
	s.runEvents = snap.RunEvents
	s.checkpoints = snap.Checkpoints
	for _, d := range snap.DeadLetters {
		s.deadLetters[d.RunID] = d
	}
	for _, c := range snap.ToolCalls {
		s.toolCallsByOpID[c.OpID] = c
	}
	if snap.NextRunID > 0 {
		s.nextRunID = snap.NextRunID
	}
	if snap.NextTaskID > 0 {
		s.nextTaskID = snap.NextTaskID
	}
	if snap.NextApprovalID > 0 {
		s.nextApprovalID = snap.NextApprovalID
	}
	if snap.NextPolicyAuditID > 0 {
		s.nextPolicyAuditID = snap.NextPolicyAuditID
	}
	if snap.NextRunEventID > 0 {
		s.nextRunEventID = snap.NextRunEventID
	}
	return nil
}

func (s *Store) saveLocked() error {
	if s.pgPool != nil {
		return s.saveToPostgres()
	}
	if s.snapshotPath == "" {
		return nil
	}
	snap := storeSnapshot{
		Agents:            []*Agent{},
		Tools:             []*Tool{},
		Guardrails:        []*GuardrailPolicy{},
		MemoryPolicies:    []*MemoryPolicy{},
		Runs:              []*AgentRun{},
		Approvals:         s.approvals,
		PolicyAudits:      s.policyAudits,
		RunEvents:         s.runEvents,
		Checkpoints:       s.checkpoints,
		DeadLetters:       []*DeadLetter{},
		ToolCalls:         []*ToolCall{},
		NextRunID:         s.nextRunID,
		NextTaskID:        s.nextTaskID,
		NextApprovalID:    s.nextApprovalID,
		NextPolicyAuditID: s.nextPolicyAuditID,
		NextRunEventID:    s.nextRunEventID,
	}
	for _, a := range s.agentsByName {
		cp := *a
		snap.Agents = append(snap.Agents, &cp)
	}
	for _, t := range s.toolsByName {
		cp := *t
		snap.Tools = append(snap.Tools, &cp)
	}
	for _, g := range s.guardrailsByName {
		cp := *g
		snap.Guardrails = append(snap.Guardrails, &cp)
	}
	for _, m := range s.memoryByName {
		cp := *m
		snap.MemoryPolicies = append(snap.MemoryPolicies, &cp)
	}
	for _, r := range s.runsByName {
		snap.Runs = append(snap.Runs, copyRun(r))
	}
	for _, d := range s.deadLetters {
		cp := *d
		snap.DeadLetters = append(snap.DeadLetters, &cp)
	}
	for _, tc := range s.toolCallsByOpID {
		cp := *tc
		snap.ToolCalls = append(snap.ToolCalls, &cp)
	}

	if err := os.MkdirAll(filepath.Dir(s.snapshotPath), 0o755); err != nil {
		return fmt.Errorf("mkdir snapshot dir: %w", err)
	}

	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return fmt.Errorf("encode snapshot: %w", err)
	}

	tmpPath := s.snapshotPath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
		return fmt.Errorf("write snapshot tmp: %w", err)
	}
	if err := os.Rename(tmpPath, s.snapshotPath); err != nil {
		return fmt.Errorf("rename snapshot: %w", err)
	}
	return nil
}

func (s *Store) CreateAgent(agent *Agent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := scopedKey(agent.TenantID, agent.Name)
	if _, exists := s.agentsByName[key]; exists {
		return ErrExists
	}
	cp := *agent
	s.agentsByName[key] = &cp
	return s.saveLocked()
}

func (s *Store) ExportTenantSnapshot(tenantID string) TenantSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := TenantSnapshot{
		TenantID:       tenantID,
		ExportedAt:     time.Now().UTC(),
		Agents:         []*Agent{},
		Tools:          []*Tool{},
		Guardrails:     []*GuardrailPolicy{},
		MemoryPolicies: []*MemoryPolicy{},
		Runs:           []*AgentRun{},
	}
	for _, a := range s.agentsByName {
		if a.TenantID == tenantID {
			cp := *a
			out.Agents = append(out.Agents, &cp)
		}
	}
	for _, t := range s.toolsByName {
		if t.TenantID == tenantID {
			cp := *t
			out.Tools = append(out.Tools, &cp)
		}
	}
	for _, g := range s.guardrailsByName {
		if g.TenantID == tenantID {
			cp := *g
			out.Guardrails = append(out.Guardrails, &cp)
		}
	}
	for _, m := range s.memoryByName {
		if m.TenantID == tenantID {
			cp := *m
			out.MemoryPolicies = append(out.MemoryPolicies, &cp)
		}
	}
	for _, r := range s.runsByName {
		if r.TenantID == tenantID {
			out.Runs = append(out.Runs, copyRun(r))
		}
	}
	return out
}

func (s *Store) ImportTenantSnapshot(snapshot TenantSnapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tenantID := snapshot.TenantID
	for _, a := range snapshot.Agents {
		cp := *a
		cp.TenantID = tenantID
		s.agentsByName[scopedKey(tenantID, cp.Name)] = &cp
	}
	for _, t := range snapshot.Tools {
		cp := *t
		cp.TenantID = tenantID
		s.toolsByName[scopedKey(tenantID, cp.Name)] = &cp
	}
	for _, g := range snapshot.Guardrails {
		cp := *g
		cp.TenantID = tenantID
		s.guardrailsByName[scopedKey(tenantID, cp.Name)] = &cp
	}
	for _, m := range snapshot.MemoryPolicies {
		cp := *m
		cp.TenantID = tenantID
		s.memoryByName[scopedKey(tenantID, cp.Name)] = &cp
	}
	for _, run := range snapshot.Runs {
		cp := copyRun(run)
		cp.TenantID = tenantID
		if cp.ID <= 0 {
			cp.ID = s.nextRunID
			s.nextRunID++
		}
		s.runsByName[scopedKey(tenantID, cp.Name)] = cp
		s.runsByID[cp.ID] = cp
		if cp.ID >= s.nextRunID {
			s.nextRunID = cp.ID + 1
		}
		for _, task := range cp.Tasks {
			if task.ID >= s.nextTaskID {
				s.nextTaskID = task.ID + 1
			}
		}
	}
	return s.saveLocked()
}

func (s *Store) ListAgents(tenantID string) []*Agent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Agent, 0)
	for _, a := range s.agentsByName {
		if a.TenantID != tenantID {
			continue
		}
		cp := *a
		out = append(out, &cp)
	}
	return out
}

func (s *Store) GetAgent(tenantID, name string) (*Agent, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	a, ok := s.agentsByName[scopedKey(tenantID, name)]
	if !ok {
		return nil, false
	}
	cp := *a
	return &cp, true
}

func (s *Store) CreateTool(tool *Tool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := scopedKey(tool.TenantID, tool.Name)
	if _, exists := s.toolsByName[key]; exists {
		return ErrExists
	}
	cp := *tool
	s.toolsByName[key] = &cp
	return s.saveLocked()
}

func (s *Store) ListTools(tenantID string) []*Tool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Tool, 0)
	for _, t := range s.toolsByName {
		if t.TenantID != tenantID {
			continue
		}
		cp := *t
		out = append(out, &cp)
	}
	return out
}

func (s *Store) CreateGuardrail(p *GuardrailPolicy) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := scopedKey(p.TenantID, p.Name)
	if _, exists := s.guardrailsByName[key]; exists {
		return ErrExists
	}
	cp := *p
	s.guardrailsByName[key] = &cp
	return s.saveLocked()
}

func (s *Store) ListGuardrails(tenantID string) []*GuardrailPolicy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*GuardrailPolicy, 0)
	for _, p := range s.guardrailsByName {
		if p.TenantID != tenantID {
			continue
		}
		cp := *p
		out = append(out, &cp)
	}
	return out
}

func (s *Store) GetGuardrail(tenantID, name string) (*GuardrailPolicy, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, ok := s.guardrailsByName[scopedKey(tenantID, name)]
	if !ok {
		return nil, false
	}
	cp := *p
	return &cp, true
}

func (s *Store) CreateMemoryPolicy(p *MemoryPolicy) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := scopedKey(p.TenantID, p.Name)
	if _, exists := s.memoryByName[key]; exists {
		return ErrExists
	}
	cp := *p
	s.memoryByName[key] = &cp
	return s.saveLocked()
}

func (s *Store) ListMemoryPolicies(tenantID string) []*MemoryPolicy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*MemoryPolicy, 0)
	for _, p := range s.memoryByName {
		if p.TenantID != tenantID {
			continue
		}
		cp := *p
		out = append(out, &cp)
	}
	return out
}

func (s *Store) ListPolicyAudits(tenantID string, runName string) []*PolicyAudit {
	s.mu.RLock()
	defer s.mu.RUnlock()
	runID := 0
	if runName != "" {
		if run, ok := s.runsByName[scopedKey(tenantID, runName)]; ok {
			runID = run.ID
		} else {
			return []*PolicyAudit{}
		}
	}
	out := make([]*PolicyAudit, 0)
	for _, audit := range s.policyAudits {
		if audit.TenantID != tenantID {
			continue
		}
		if runID > 0 && audit.RunID != runID {
			continue
		}
		cp := *audit
		out = append(out, &cp)
	}
	return out
}

func (s *Store) ListRunEvents(tenantID, runName string, limit int, cursorID int, since *time.Time) []RunEvent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	run, ok := s.runsByName[scopedKey(tenantID, runName)]
	if !ok {
		return []RunEvent{}
	}
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	events := make([]RunEvent, 0)
	for _, ev := range s.runEvents {
		if ev.RunID != run.ID {
			continue
		}
		if cursorID > 0 && ev.ID <= cursorID {
			continue
		}
		if since != nil && ev.CreatedAt.Before(*since) {
			continue
		}
		events = append(events, RunEvent{
			ID:        ev.ID,
			TenantID:  ev.TenantID,
			RunID:     ev.RunID,
			Type:      ev.Type,
			TaskID:    ev.TaskID,
			Payload:   ev.Payload,
			CreatedAt: ev.CreatedAt,
		})
		if len(events) >= limit {
			break
		}
	}
	return events
}

func (s *Store) SLAMetrics() map[string]float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := time.Now().UTC()
	running := 0.0
	waitingApproval := 0.0
	stuckRunning := 0.0
	stuckWaitingApproval := 0.0
	for _, run := range s.runsByName {
		switch run.Phase {
		case PhaseRunning:
			running++
			if now.Sub(run.UpdatedAt) > 5*time.Minute {
				stuckRunning++
			}
		case PhaseWaitingApproval:
			waitingApproval++
			if now.Sub(run.UpdatedAt) > 15*time.Minute {
				stuckWaitingApproval++
			}
		}
	}
	return map[string]float64{
		"orchestrator_runs_running":                running,
		"orchestrator_runs_waiting_approval":       waitingApproval,
		"orchestrator_runs_stuck_running":          stuckRunning,
		"orchestrator_runs_stuck_waiting_approval": stuckWaitingApproval,
		"orchestrator_dlq_entries":                 float64(len(s.deadLetters)),
	}
}

func (s *Store) appendRunEventLocked(run *AgentRun, taskID int, eventType string, payload map[string]interface{}) {
	ev := &RunEvent{
		ID:        s.nextRunEventID,
		TenantID:  run.TenantID,
		RunID:     run.ID,
		TaskID:    taskID,
		Type:      eventType,
		Payload:   payload,
		CreatedAt: time.Now().UTC(),
	}
	s.nextRunEventID++
	s.runEvents = append(s.runEvents, ev)
}

func (s *Store) CreateRun(run *AgentRun) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := scopedKey(run.TenantID, run.Name)
	if _, exists := s.runsByName[key]; exists {
		return ErrExists
	}
	now := time.Now().UTC()
	cp := *run
	cp.ID = s.nextRunID
	s.nextRunID++
	if cp.Version == 0 {
		cp.Version = 1
	}
	cp.CreatedAt = now
	cp.UpdatedAt = now
	if cp.Inputs == nil {
		cp.Inputs = map[string]interface{}{}
	}
	if cp.Constraints == nil {
		cp.Constraints = map[string]interface{}{}
	}
	cp.Tasks = []*Task{}
	s.runsByName[key] = &cp
	s.runsByID[cp.ID] = &cp
	s.appendRunEventLocked(&cp, 0, "run_created", map[string]interface{}{"phase": cp.Phase, "version": cp.Version})
	return s.saveLocked()
}

func (s *Store) ListRuns(tenantID string) []*AgentRun {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*AgentRun, 0)
	for _, r := range s.runsByName {
		if r.TenantID != tenantID {
			continue
		}
		out = append(out, copyRun(r))
	}
	return out
}

func (s *Store) GetRun(tenantID, name string) (*AgentRun, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.runsByName[scopedKey(tenantID, name)]
	if !ok {
		return nil, false
	}
	return copyRun(r), true
}

func (s *Store) findRunLocked(tenantID, name string) (*AgentRun, bool) {
	r, ok := s.runsByName[scopedKey(tenantID, name)]
	return r, ok
}

func (s *Store) listActiveRunNames() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0)
	for key, run := range s.runsByName {
		if run.Phase == PhasePending || run.Phase == PhaseRunning || run.Phase == PhaseWaitingApproval {
			out = append(out, key)
		}
	}
	return out
}

func (s *Store) getRunByScopedKeyLocked(key string) (*AgentRun, bool) {
	r, ok := s.runsByName[key]
	return r, ok
}

func (s *Store) getTaskByIDLocked(run *AgentRun, taskID int) (*Task, bool) {
	for _, t := range run.Tasks {
		if t.ID == taskID {
			return t, true
		}
	}
	return nil, false
}

func (s *Store) countActiveRunsForAgentLocked(tenantID, agentRef string, excludeRunID int) int {
	count := 0
	for _, run := range s.runsByName {
		if run.TenantID != tenantID || run.AgentRef != agentRef {
			continue
		}
		if excludeRunID > 0 && run.ID == excludeRunID {
			continue
		}
		if run.Phase == PhasePending || run.Phase == PhaseRunning || run.Phase == PhaseWaitingApproval {
			count++
		}
	}
	return count
}

func (s *Store) activeResourceUsageByPoolLocked(tenantID string, excludeRunID int) map[string]struct{ CPU, Memory int } {
	out := map[string]struct{ CPU, Memory int }{}
	for _, run := range s.runsByName {
		if run.TenantID != tenantID {
			continue
		}
		if excludeRunID > 0 && run.ID == excludeRunID {
			continue
		}
		if run.Phase != PhasePending && run.Phase != PhaseRunning && run.Phase != PhaseWaitingApproval {
			continue
		}
		agent, ok := s.agentsByName[scopedKey(run.TenantID, run.AgentRef)]
		if !ok {
			continue
		}
		pool := strings.TrimSpace(agent.RequiredPool)
		if pool == "" {
			pool = "default"
		}
		cur := out[pool]
		cur.CPU += max(agent.CPURequestMilli, 100)
		cur.Memory += max(agent.MemoryRequestMB, 128)
		out[pool] = cur
	}
	return out
}

func (s *Store) rolloutOutcomesLocked(tenantID, requestedAgent, canaryRef string, window time.Duration) (samples int, failures int) {
	cutoff := time.Now().UTC().Add(-window)
	for _, run := range s.runsByName {
		if run.TenantID != tenantID {
			continue
		}
		if run.RequestedAgentRef != requestedAgent {
			continue
		}
		if run.AgentRef != canaryRef {
			continue
		}
		if run.UpdatedAt.Before(cutoff) {
			continue
		}
		if run.Phase != PhaseSucceeded && run.Phase != PhaseFailed && run.Phase != PhaseCancelled {
			continue
		}
		samples++
		if run.Phase == PhaseFailed || run.Phase == PhaseCancelled {
			failures++
		}
	}
	return samples, failures
}

func (s *Store) appendCheckpoint(runID, taskID int, step string, state map[string]interface{}) {
	s.checkpoints = append(s.checkpoints, &Checkpoint{RunID: runID, TaskID: taskID, Step: step, State: state, CreatedAt: time.Now().UTC()})
	if run, ok := s.runsByID[runID]; ok {
		s.appendRunEventLocked(run, taskID, "checkpoint", map[string]interface{}{"step": step, "state": state})
	}
	_ = s.saveLocked()
}

func (s *Store) addTaskLocked(run *AgentRun, key, prompt string, status TaskStatus) *Task {
	t := &Task{ID: s.nextTaskID, Key: key, Prompt: prompt, Status: status, Version: 1}
	s.nextTaskID++
	run.Tasks = append(run.Tasks, t)
	s.appendRunEventLocked(run, t.ID, "task_created", map[string]interface{}{"taskKey": t.Key, "status": t.Status, "version": t.Version})
	run.UpdatedAt = time.Now().UTC()
	_ = s.saveLocked()
	return t
}

func (s *Store) createApprovalLocked(run *AgentRun, task *Task, decision Decision, actor string) *Approval {
	a := &Approval{
		ID:        s.nextApprovalID,
		RunID:     run.ID,
		TaskID:    task.ID,
		Action:    task.BlockedAction,
		Decision:  decision,
		Actor:     actor,
		CreatedAt: time.Now().UTC(),
	}
	s.nextApprovalID++
	s.approvals = append(s.approvals, a)
	s.appendRunEventLocked(run, task.ID, "approval", map[string]interface{}{"decision": decision, "actor": actor})
	_ = s.saveLocked()
	return a
}

func (s *Store) createPolicyAuditLocked(run *AgentRun, task *Task, decision, ruleRef, inputHash, actor string) *PolicyAudit {
	a := &PolicyAudit{
		ID:        s.nextPolicyAuditID,
		TenantID:  run.TenantID,
		RunID:     run.ID,
		TaskID:    task.ID,
		Decision:  decision,
		RuleRef:   ruleRef,
		InputHash: inputHash,
		Actor:     actor,
		CreatedAt: time.Now().UTC(),
	}
	s.nextPolicyAuditID++
	s.policyAudits = append(s.policyAudits, a)
	s.appendRunEventLocked(run, task.ID, "policy_audit", map[string]interface{}{
		"decision":  decision,
		"ruleRef":   ruleRef,
		"inputHash": inputHash,
		"actor":     actor,
	})
	_ = s.saveLocked()
	return a
}

func (s *Store) markDLQLocked(runID int, reason string) {
	now := time.Now().UTC()
	if existing, exists := s.deadLetters[runID]; exists {
		existing.Attempts++
		existing.Reason = reason
		existing.LastError = reason
		existing.LastSeen = now
		_ = s.saveLocked()
		return
	}
	s.deadLetters[runID] = &DeadLetter{
		RunID:     runID,
		Reason:    reason,
		LastError: reason,
		Attempts:  1,
		FirstSeen: now,
		LastSeen:  now,
		CreatedAt: now,
	}
	_ = s.saveLocked()
}

func (s *Store) executeToolLocked(taskID int, toolName, opID, prompt string) string {
	if call, ok := s.toolCallsByOpID[opID]; ok {
		return call.Output
	}
	output := fmt.Sprintf("[%s] completed task %d: %s", toolName, taskID, truncate(prompt, 120))
	s.toolCallsByOpID[opID] = &ToolCall{OpID: opID, TaskID: taskID, ToolName: toolName, Output: output, CreatedAt: time.Now().UTC()}
	_ = s.saveLocked()
	return output
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

func (s *Store) ensureSchema(ctx context.Context) error {
	if s.pgPool == nil {
		return nil
	}
	_, err := s.pgPool.Exec(ctx, `
CREATE TABLE IF NOT EXISTS tenants (
  id TEXT PRIMARY KEY,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS agents (
  tenant_id TEXT NOT NULL,
  name TEXT NOT NULL,
  spec JSONB NOT NULL,
  PRIMARY KEY (tenant_id, name)
);
CREATE TABLE IF NOT EXISTS tools (
  tenant_id TEXT NOT NULL,
  name TEXT NOT NULL,
  spec JSONB NOT NULL,
  PRIMARY KEY (tenant_id, name)
);
CREATE TABLE IF NOT EXISTS guardrail_policies (
  tenant_id TEXT NOT NULL,
  name TEXT NOT NULL,
  spec JSONB NOT NULL,
  PRIMARY KEY (tenant_id, name)
);
CREATE TABLE IF NOT EXISTS memory_policies (
  tenant_id TEXT NOT NULL,
  name TEXT NOT NULL,
  spec JSONB NOT NULL,
  PRIMARY KEY (tenant_id, name)
);
CREATE TABLE IF NOT EXISTS runs (
  id BIGINT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  name TEXT NOT NULL,
  agent_ref TEXT NOT NULL,
  phase TEXT NOT NULL,
  goal TEXT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS tasks (
  id BIGINT PRIMARY KEY,
  run_id BIGINT NOT NULL,
  task_key TEXT NOT NULL,
  status TEXT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS checkpoints (
  id BIGSERIAL PRIMARY KEY,
  run_id BIGINT NOT NULL,
  task_id BIGINT NOT NULL,
  step TEXT NOT NULL,
  state JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS approvals (
  id BIGINT PRIMARY KEY,
  run_id BIGINT NOT NULL,
  task_id BIGINT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS tool_calls (
  op_id TEXT PRIMARY KEY,
  run_id BIGINT NOT NULL,
  task_id BIGINT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS dead_letters (
  run_id BIGINT PRIMARY KEY,
  reason TEXT NOT NULL,
  last_error TEXT,
  attempts INTEGER NOT NULL DEFAULT 1,
  first_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS policy_audits (
  id BIGINT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  run_id BIGINT NOT NULL,
  task_id BIGINT NOT NULL,
  decision TEXT NOT NULL,
  rule_ref TEXT,
  input_hash TEXT,
  actor TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS run_events (
  id BIGINT PRIMARY KEY,
  tenant_id TEXT NOT NULL,
  run_id BIGINT NOT NULL,
  task_id BIGINT,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`)
	if err != nil {
		return fmt.Errorf("ensure schema: %w", err)
	}
	return nil
}

func (s *Store) loadFromPostgres() error {
	ctx := context.Background()
	rows, err := s.pgPool.Query(ctx, `SELECT tenant_id, name, spec FROM agents`)
	if err != nil {
		return fmt.Errorf("load agents: %w", err)
	}
	for rows.Next() {
		var tenantID, name string
		var spec []byte
		if err := rows.Scan(&tenantID, &name, &spec); err != nil {
			return err
		}
		var agent Agent
		if err := json.Unmarshal(spec, &agent); err != nil {
			return err
		}
		agent.TenantID = tenantID
		agent.Name = name
		s.agentsByName[scopedKey(tenantID, name)] = &agent
	}
	rows.Close()

	rows, err = s.pgPool.Query(ctx, `SELECT tenant_id, name, spec FROM tools`)
	if err != nil {
		return fmt.Errorf("load tools: %w", err)
	}
	for rows.Next() {
		var tenantID, name string
		var spec []byte
		if err := rows.Scan(&tenantID, &name, &spec); err != nil {
			return err
		}
		var tool Tool
		if err := json.Unmarshal(spec, &tool); err != nil {
			return err
		}
		tool.TenantID = tenantID
		tool.Name = name
		s.toolsByName[scopedKey(tenantID, name)] = &tool
	}
	rows.Close()

	rows, err = s.pgPool.Query(ctx, `SELECT tenant_id, name, spec FROM guardrail_policies`)
	if err != nil {
		return fmt.Errorf("load guardrails: %w", err)
	}
	for rows.Next() {
		var tenantID, name string
		var spec []byte
		if err := rows.Scan(&tenantID, &name, &spec); err != nil {
			return err
		}
		var pol GuardrailPolicy
		if err := json.Unmarshal(spec, &pol); err != nil {
			return err
		}
		pol.TenantID = tenantID
		pol.Name = name
		s.guardrailsByName[scopedKey(tenantID, name)] = &pol
	}
	rows.Close()

	rows, err = s.pgPool.Query(ctx, `SELECT tenant_id, name, spec FROM memory_policies`)
	if err != nil {
		return fmt.Errorf("load memory policies: %w", err)
	}
	for rows.Next() {
		var tenantID, name string
		var spec []byte
		if err := rows.Scan(&tenantID, &name, &spec); err != nil {
			return err
		}
		var mem MemoryPolicy
		if err := json.Unmarshal(spec, &mem); err != nil {
			return err
		}
		mem.TenantID = tenantID
		mem.Name = name
		s.memoryByName[scopedKey(tenantID, name)] = &mem
	}
	rows.Close()

	maxRunID := 0
	rows, err = s.pgPool.Query(ctx, `SELECT id, tenant_id, name, payload, created_at, updated_at FROM runs`)
	if err != nil {
		return fmt.Errorf("load runs: %w", err)
	}
	for rows.Next() {
		var id int
		var tenantID, name string
		var payload []byte
		var createdAt, updatedAt time.Time
		if err := rows.Scan(&id, &tenantID, &name, &payload, &createdAt, &updatedAt); err != nil {
			return err
		}
		var run AgentRun
		if err := json.Unmarshal(payload, &run); err != nil {
			return err
		}
		run.ID = id
		run.TenantID = tenantID
		run.Name = name
		run.CreatedAt = createdAt
		run.UpdatedAt = updatedAt
		run.Tasks = []*Task{}
		s.runsByName[scopedKey(tenantID, name)] = &run
		s.runsByID[id] = &run
		if id > maxRunID {
			maxRunID = id
		}
	}
	rows.Close()

	maxTaskID := 0
	rows, err = s.pgPool.Query(ctx, `SELECT id, run_id, payload FROM tasks`)
	if err != nil {
		return fmt.Errorf("load tasks: %w", err)
	}
	for rows.Next() {
		var id, runID int
		var payload []byte
		if err := rows.Scan(&id, &runID, &payload); err != nil {
			return err
		}
		run := s.runsByID[runID]
		if run == nil {
			continue
		}
		var task Task
		if err := json.Unmarshal(payload, &task); err != nil {
			return err
		}
		task.ID = id
		run.Tasks = append(run.Tasks, &task)
		if id > maxTaskID {
			maxTaskID = id
		}
	}
	rows.Close()

	maxApprovalID := 0
	rows, err = s.pgPool.Query(ctx, `SELECT id, payload FROM approvals`)
	if err != nil {
		return fmt.Errorf("load approvals: %w", err)
	}
	for rows.Next() {
		var id int
		var payload []byte
		if err := rows.Scan(&id, &payload); err != nil {
			return err
		}
		var approval Approval
		if err := json.Unmarshal(payload, &approval); err != nil {
			return err
		}
		approval.ID = id
		s.approvals = append(s.approvals, &approval)
		if id > maxApprovalID {
			maxApprovalID = id
		}
	}
	rows.Close()

	maxPolicyAuditID := 0
	rows, err = s.pgPool.Query(ctx, `SELECT id, tenant_id, run_id, task_id, decision, rule_ref, input_hash, actor, created_at FROM policy_audits`)
	if err == nil {
		for rows.Next() {
			var a PolicyAudit
			if err := rows.Scan(&a.ID, &a.TenantID, &a.RunID, &a.TaskID, &a.Decision, &a.RuleRef, &a.InputHash, &a.Actor, &a.CreatedAt); err != nil {
				return err
			}
			s.policyAudits = append(s.policyAudits, &a)
			if a.ID > maxPolicyAuditID {
				maxPolicyAuditID = a.ID
			}
		}
		rows.Close()
	}

	maxRunEventID := 0
	rows, err = s.pgPool.Query(ctx, `SELECT id, tenant_id, run_id, task_id, event_type, payload, created_at FROM run_events`)
	if err == nil {
		for rows.Next() {
			var ev RunEvent
			var payload []byte
			if err := rows.Scan(&ev.ID, &ev.TenantID, &ev.RunID, &ev.TaskID, &ev.Type, &payload, &ev.CreatedAt); err != nil {
				return err
			}
			if err := json.Unmarshal(payload, &ev.Payload); err != nil {
				return err
			}
			s.runEvents = append(s.runEvents, &ev)
			if ev.ID > maxRunEventID {
				maxRunEventID = ev.ID
			}
		}
		rows.Close()
	}

	rows, err = s.pgPool.Query(ctx, `SELECT run_id, task_id, step, state, created_at FROM checkpoints`)
	if err != nil {
		return fmt.Errorf("load checkpoints: %w", err)
	}
	for rows.Next() {
		var ck Checkpoint
		var state []byte
		if err := rows.Scan(&ck.RunID, &ck.TaskID, &ck.Step, &state, &ck.CreatedAt); err != nil {
			return err
		}
		if err := json.Unmarshal(state, &ck.State); err != nil {
			return err
		}
		s.checkpoints = append(s.checkpoints, &ck)
	}
	rows.Close()

	rows, err = s.pgPool.Query(ctx, `SELECT run_id, reason, last_error, attempts, first_seen, last_seen, created_at FROM dead_letters`)
	if err == nil {
		for rows.Next() {
			var d DeadLetter
			if err := rows.Scan(&d.RunID, &d.Reason, &d.LastError, &d.Attempts, &d.FirstSeen, &d.LastSeen, &d.CreatedAt); err != nil {
				return err
			}
			s.deadLetters[d.RunID] = &d
		}
		rows.Close()
	}

	rows, err = s.pgPool.Query(ctx, `SELECT op_id, task_id, payload, created_at FROM tool_calls`)
	if err == nil {
		for rows.Next() {
			var tc ToolCall
			var payload []byte
			if err := rows.Scan(&tc.OpID, &tc.TaskID, &payload, &tc.CreatedAt); err != nil {
				return err
			}
			if err := json.Unmarshal(payload, &tc); err != nil {
				return err
			}
			s.toolCallsByOpID[tc.OpID] = &tc
		}
		rows.Close()
	}

	s.nextRunID = maxRunID + 1
	if s.nextRunID <= 0 {
		s.nextRunID = 1
	}
	s.nextTaskID = maxTaskID + 1
	if s.nextTaskID <= 0 {
		s.nextTaskID = 1
	}
	s.nextApprovalID = maxApprovalID + 1
	if s.nextApprovalID <= 0 {
		s.nextApprovalID = 1
	}
	s.nextPolicyAuditID = maxPolicyAuditID + 1
	if s.nextPolicyAuditID <= 0 {
		s.nextPolicyAuditID = 1
	}
	s.nextRunEventID = maxRunEventID + 1
	if s.nextRunEventID <= 0 {
		s.nextRunEventID = 1
	}
	return nil
}

func (s *Store) saveToPostgres() error {
	ctx := context.Background()
	tx, err := s.pgPool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	tenantSet := map[string]bool{}
	for _, a := range s.agentsByName {
		tenantSet[a.TenantID] = true
	}
	for _, t := range s.toolsByName {
		tenantSet[t.TenantID] = true
	}
	for _, p := range s.guardrailsByName {
		tenantSet[p.TenantID] = true
	}
	for _, m := range s.memoryByName {
		tenantSet[m.TenantID] = true
	}
	for _, r := range s.runsByName {
		tenantSet[r.TenantID] = true
	}
	for tid := range tenantSet {
		if tid == "" {
			continue
		}
		if _, err := tx.Exec(ctx, `INSERT INTO tenants (id) VALUES ($1) ON CONFLICT (id) DO NOTHING`, tid); err != nil {
			return err
		}
	}

	for _, a := range s.agentsByName {
		spec, _ := json.Marshal(a)
		if _, err := tx.Exec(ctx, `INSERT INTO agents (tenant_id, name, spec) VALUES ($1,$2,$3::jsonb)
ON CONFLICT (tenant_id, name) DO UPDATE SET spec=EXCLUDED.spec`, a.TenantID, a.Name, spec); err != nil {
			return err
		}
	}
	for _, t := range s.toolsByName {
		spec, _ := json.Marshal(t)
		if _, err := tx.Exec(ctx, `INSERT INTO tools (tenant_id, name, spec) VALUES ($1,$2,$3::jsonb)
ON CONFLICT (tenant_id, name) DO UPDATE SET spec=EXCLUDED.spec`, t.TenantID, t.Name, spec); err != nil {
			return err
		}
	}
	for _, p := range s.guardrailsByName {
		spec, _ := json.Marshal(p)
		if _, err := tx.Exec(ctx, `INSERT INTO guardrail_policies (tenant_id, name, spec) VALUES ($1,$2,$3::jsonb)
ON CONFLICT (tenant_id, name) DO UPDATE SET spec=EXCLUDED.spec`, p.TenantID, p.Name, spec); err != nil {
			return err
		}
	}
	for _, m := range s.memoryByName {
		spec, _ := json.Marshal(m)
		if _, err := tx.Exec(ctx, `INSERT INTO memory_policies (tenant_id, name, spec) VALUES ($1,$2,$3::jsonb)
ON CONFLICT (tenant_id, name) DO UPDATE SET spec=EXCLUDED.spec`, m.TenantID, m.Name, spec); err != nil {
			return err
		}
	}
	runIDs := make([]int, 0)
	taskIDs := make([]int, 0)
	approvalIDs := make([]int, 0)
	auditIDs := make([]int, 0)
	eventIDs := make([]int, 0)
	toolCallIDs := make([]string, 0)
	for _, r := range s.runsByName {
		runIDs = append(runIDs, r.ID)
		payload, _ := json.Marshal(r)
		if _, err := tx.Exec(ctx, `INSERT INTO runs (id, tenant_id, name, agent_ref, phase, goal, payload, created_at, updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9)
ON CONFLICT (id) DO UPDATE SET tenant_id=EXCLUDED.tenant_id,name=EXCLUDED.name,agent_ref=EXCLUDED.agent_ref,phase=EXCLUDED.phase,goal=EXCLUDED.goal,payload=EXCLUDED.payload,updated_at=EXCLUDED.updated_at`,
			r.ID, r.TenantID, r.Name, r.AgentRef, string(r.Phase), r.Goal, payload, r.CreatedAt, r.UpdatedAt); err != nil {
			return err
		}
		for _, task := range r.Tasks {
			taskIDs = append(taskIDs, task.ID)
			p, _ := json.Marshal(task)
			if _, err := tx.Exec(ctx, `INSERT INTO tasks (id, run_id, task_key, status, payload, created_at, updated_at) VALUES ($1,$2,$3,$4,$5::jsonb,NOW(),NOW())
ON CONFLICT (id) DO UPDATE SET run_id=EXCLUDED.run_id,task_key=EXCLUDED.task_key,status=EXCLUDED.status,payload=EXCLUDED.payload,updated_at=NOW()`,
				task.ID, r.ID, task.Key, string(task.Status), p); err != nil {
				return err
			}
		}
	}
	for _, c := range s.checkpoints {
		state, _ := json.Marshal(c.State)
		if _, err := tx.Exec(ctx, `INSERT INTO checkpoints (run_id, task_id, step, state, created_at) VALUES ($1,$2,$3,$4::jsonb,$5)
ON CONFLICT DO NOTHING`,
			c.RunID, c.TaskID, c.Step, state, c.CreatedAt); err != nil {
			return err
		}
	}
	for _, a := range s.approvals {
		approvalIDs = append(approvalIDs, a.ID)
		payload, _ := json.Marshal(a)
		if _, err := tx.Exec(ctx, `INSERT INTO approvals (id, run_id, task_id, payload, created_at) VALUES ($1,$2,$3,$4::jsonb,$5)
ON CONFLICT (id) DO UPDATE SET payload=EXCLUDED.payload, created_at=EXCLUDED.created_at`,
			a.ID, a.RunID, a.TaskID, payload, a.CreatedAt); err != nil {
			return err
		}
	}
	for _, p := range s.policyAudits {
		auditIDs = append(auditIDs, p.ID)
		if _, err := tx.Exec(ctx, `INSERT INTO policy_audits (id, tenant_id, run_id, task_id, decision, rule_ref, input_hash, actor, created_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
ON CONFLICT (id) DO UPDATE SET decision=EXCLUDED.decision, rule_ref=EXCLUDED.rule_ref, input_hash=EXCLUDED.input_hash, actor=EXCLUDED.actor, created_at=EXCLUDED.created_at`,
			p.ID, p.TenantID, p.RunID, p.TaskID, p.Decision, p.RuleRef, p.InputHash, p.Actor, p.CreatedAt); err != nil {
			return err
		}
	}
	for _, ev := range s.runEvents {
		eventIDs = append(eventIDs, ev.ID)
		payload, _ := json.Marshal(ev.Payload)
		if _, err := tx.Exec(ctx, `INSERT INTO run_events (id, tenant_id, run_id, task_id, event_type, payload, created_at) VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7)
ON CONFLICT (id) DO UPDATE SET tenant_id=EXCLUDED.tenant_id, run_id=EXCLUDED.run_id, task_id=EXCLUDED.task_id, event_type=EXCLUDED.event_type, payload=EXCLUDED.payload, created_at=EXCLUDED.created_at`,
			ev.ID, ev.TenantID, ev.RunID, ev.TaskID, ev.Type, payload, ev.CreatedAt); err != nil {
			return err
		}
	}
	for _, tc := range s.toolCallsByOpID {
		toolCallIDs = append(toolCallIDs, tc.OpID)
		payload, _ := json.Marshal(tc)
		runID := 0
		for _, r := range s.runsByName {
			for _, t := range r.Tasks {
				if t.ID == tc.TaskID {
					runID = r.ID
					break
				}
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO tool_calls (op_id, run_id, task_id, payload, created_at) VALUES ($1,$2,$3,$4::jsonb,$5)
ON CONFLICT (op_id) DO UPDATE SET payload=EXCLUDED.payload, created_at=EXCLUDED.created_at`,
			tc.OpID, runID, tc.TaskID, payload, tc.CreatedAt); err != nil {
			return err
		}
	}
	for _, d := range s.deadLetters {
		if _, err := tx.Exec(ctx, `INSERT INTO dead_letters (run_id, reason, last_error, attempts, first_seen, last_seen, created_at) VALUES ($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT (run_id) DO UPDATE SET reason=EXCLUDED.reason, last_error=EXCLUDED.last_error, attempts=EXCLUDED.attempts, first_seen=EXCLUDED.first_seen, last_seen=EXCLUDED.last_seen, created_at=EXCLUDED.created_at`,
			d.RunID, d.Reason, d.LastError, d.Attempts, d.FirstSeen, d.LastSeen, d.CreatedAt); err != nil {
			return err
		}
	}
	if len(runIDs) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM runs WHERE id <> ALL($1::bigint[])`, runIDs); err != nil {
			return err
		}
	} else {
		if _, err := tx.Exec(ctx, `DELETE FROM runs`); err != nil {
			return err
		}
	}
	if len(taskIDs) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM tasks WHERE id <> ALL($1::bigint[])`, taskIDs); err != nil {
			return err
		}
	} else {
		if _, err := tx.Exec(ctx, `DELETE FROM tasks`); err != nil {
			return err
		}
	}
	if len(approvalIDs) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM approvals WHERE id <> ALL($1::bigint[])`, approvalIDs); err != nil {
			return err
		}
	} else {
		if _, err := tx.Exec(ctx, `DELETE FROM approvals`); err != nil {
			return err
		}
	}
	if len(auditIDs) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM policy_audits WHERE id <> ALL($1::bigint[])`, auditIDs); err != nil {
			return err
		}
	} else {
		if _, err := tx.Exec(ctx, `DELETE FROM policy_audits`); err != nil {
			return err
		}
	}
	if len(toolCallIDs) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM tool_calls WHERE op_id <> ALL($1::text[])`, toolCallIDs); err != nil {
			return err
		}
	} else {
		if _, err := tx.Exec(ctx, `DELETE FROM tool_calls`); err != nil {
			return err
		}
	}
	if len(eventIDs) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM run_events WHERE id <> ALL($1::bigint[])`, eventIDs); err != nil {
			return err
		}
	} else {
		if _, err := tx.Exec(ctx, `DELETE FROM run_events`); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
