package orchestrator

import "testing"

func TestEvaluateTaskPolicyExpression(t *testing.T) {
	task := &Task{Prompt: "Send customer email update", Status: TaskRunning}
	run := &AgentRun{CostUSD: 1.5, Constraints: map[string]interface{}{}}
	policy := &GuardrailPolicy{Rules: []map[string]interface{}{{
		"expr":   "tool == 'email-send' && recipient_external == true",
		"action": "require_approval",
	}}}

	decision := evaluateTaskPolicy(task, run, policy)
	if decision.Action != "require_approval" {
		t.Fatalf("expected require_approval, got %s", decision.Action)
	}
}

func TestEvaluateTaskPolicyConstraint(t *testing.T) {
	task := &Task{Prompt: "notify customer", Status: TaskRunning}
	run := &AgentRun{Constraints: map[string]interface{}{"requireApprovalFor": []interface{}{"external_send"}}}
	decision := evaluateTaskPolicy(task, run, nil)
	if decision.Action != "require_approval" {
		t.Fatalf("expected require_approval from run constraint, got %s", decision.Action)
	}
}
