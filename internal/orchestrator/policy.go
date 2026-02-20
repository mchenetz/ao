package orchestrator

import (
	"strings"

	"github.com/Knetic/govaluate"
)

func evaluateTaskPolicy(task *Task, run *AgentRun, policy *GuardrailPolicy) PolicyDecision {
	if task.ApprovalGranted {
		return PolicyDecision{Action: "allow"}
	}

	prompt := strings.ToLower(task.Prompt)
	if requiresExternalApproval(run.Constraints) {
		if strings.Contains(prompt, "email") || strings.Contains(prompt, "send") || strings.Contains(prompt, "notify") {
			return PolicyDecision{Action: "require_approval", Reason: "Run constraint requires approval for external_send"}
		}
	}

	if policy == nil {
		return PolicyDecision{Action: "allow"}
	}

	params := map[string]interface{}{
		"tool":                  inferTool(prompt),
		"recipient_external":    strings.Contains(prompt, "email") || strings.Contains(prompt, "customer"),
		"estimated_cost_usd":    run.CostUSD,
		"contains_pii":          strings.Contains(prompt, "ssn") || strings.Contains(prompt, "pii"),
		"destination_untrusted": strings.Contains(prompt, "public") || strings.Contains(prompt, "external"),
	}

	for _, rule := range policy.Rules {
		exprText, _ := rule["expr"].(string)
		if exprText == "" {
			exprText, _ = rule["match"].(string) // backwards compatibility
		}
		if exprText == "" {
			continue
		}
		action, _ := rule["action"].(string)
		if action == "" {
			action = "allow"
		}
		expr, err := govaluate.NewEvaluableExpression(exprText)
		if err != nil {
			continue
		}
		result, err := expr.Evaluate(params)
		if err != nil {
			continue
		}
		matched, ok := result.(bool)
		if ok && matched {
			return PolicyDecision{Action: action, Reason: "Matched rule: " + exprText}
		}
	}

	return PolicyDecision{Action: "allow"}
}

func inferTool(prompt string) string {
	if strings.Contains(prompt, "email") || strings.Contains(prompt, "send") {
		return "email-send"
	}
	return "default-tool"
}

func requiresExternalApproval(constraints map[string]interface{}) bool {
	raw, ok := constraints["requireApprovalFor"]
	if !ok {
		return false
	}
	items, ok := raw.([]interface{})
	if !ok {
		return false
	}
	for _, item := range items {
		if v, ok := item.(string); ok && v == "external_send" {
			return true
		}
	}
	return false
}
