package orchestrator

import "time"

type RunPhase string

type TaskStatus string

type Decision string

const (
	PhasePending         RunPhase = "Pending"
	PhaseRunning         RunPhase = "Running"
	PhaseWaitingApproval RunPhase = "WaitingApproval"
	PhaseSucceeded       RunPhase = "Succeeded"
	PhaseFailed          RunPhase = "Failed"
	PhaseCancelled       RunPhase = "Cancelled"
)

const (
	TaskCreated         TaskStatus = "Created"
	TaskReady           TaskStatus = "Ready"
	TaskRunning         TaskStatus = "Running"
	TaskWaitingApproval TaskStatus = "WaitingApproval"
	TaskSucceeded       TaskStatus = "Succeeded"
	TaskFailed          TaskStatus = "Failed"
)

const (
	DecisionApproved Decision = "approved"
	DecisionRejected Decision = "rejected"
)

type Agent struct {
	TenantID           string   `json:"tenantId,omitempty"`
	Name               string   `json:"name"`
	PreferredModels    []string `json:"preferredModels"`
	MaxTokensPerRun    int      `json:"maxTokensPerRun"`
	MaxCostUSD         float64  `json:"maxCostUsd"`
	InstructionsRef    string   `json:"instructionsRef"`
	Tools              []string `json:"tools"`
	GuardrailPolicyRef string   `json:"guardrailPolicyRef,omitempty"`
	MemoryPolicyRef    string   `json:"memoryPolicyRef,omitempty"`
	RequiredPool       string   `json:"requiredPool,omitempty"`
	MaxConcurrentRuns  int      `json:"maxConcurrentRuns,omitempty"`
	CPURequestMilli    int      `json:"cpuRequestMilli,omitempty"`
	MemoryRequestMB    int      `json:"memoryRequestMb,omitempty"`
	Priority           int      `json:"priority,omitempty"`
	AntiAffinityKey    string   `json:"antiAffinityKey,omitempty"`
	RolloutMode        string   `json:"rolloutMode,omitempty"`
	CanaryRef          string   `json:"canaryRef,omitempty"`
	CanaryWeight       int      `json:"canaryWeight,omitempty"`
	ActiveRef          string   `json:"activeRef,omitempty"`
	AutoPromote        bool     `json:"autoPromote,omitempty"`
	AutoRollback       bool     `json:"autoRollback,omitempty"`
	PromoteStepPercent int      `json:"promoteStepPercent,omitempty"`
	MinRolloutSamples  int      `json:"minRolloutSamples,omitempty"`
	FailureThreshold   float64  `json:"failureThreshold,omitempty"`
}

type Tool struct {
	TenantID     string   `json:"tenantId,omitempty"`
	Name         string   `json:"name"`
	Runtime      string   `json:"runtime"`
	AuthRef      string   `json:"authRef"`
	Endpoint     string   `json:"endpoint,omitempty"`
	TimeoutMS    int      `json:"timeoutMs"`
	Idempotent   bool     `json:"idempotent"`
	RiskLevel    string   `json:"riskLevel"`
	AllowDomains []string `json:"allowDomains"`
}

type GuardrailPolicy struct {
	TenantID string                   `json:"tenantId,omitempty"`
	Name     string                   `json:"name"`
	Rules    []map[string]interface{} `json:"rules"`
}

type MemoryPolicy struct {
	TenantID      string                 `json:"tenantId,omitempty"`
	Name          string                 `json:"name"`
	Namespaces    []string               `json:"namespaces"`
	Retrieval     map[string]interface{} `json:"retrieval"`
	RetentionDays map[string]interface{} `json:"retentionDays"`
	WriteFilters  map[string]interface{} `json:"writeFilters"`
}

type Task struct {
	ID               int        `json:"-"`
	Key              string     `json:"key"`
	Prompt           string     `json:"-"`
	Status           TaskStatus `json:"status"`
	Version          int        `json:"version"`
	Attempts         int        `json:"attempts"`
	WorkerID         string     `json:"-"`
	Output           string     `json:"output,omitempty"`
	RequiresApproval bool       `json:"requiresApproval"`
	ApprovalGranted  bool       `json:"-"`
	BlockedAction    string     `json:"blockedAction,omitempty"`
	OpID             string     `json:"-"`
}

type AgentRun struct {
	ID                int                    `json:"-"`
	TenantID          string                 `json:"tenantId,omitempty"`
	Name              string                 `json:"name"`
	RequestedAgentRef string                 `json:"requestedAgentRef,omitempty"`
	AgentRef          string                 `json:"agentRef"`
	Goal              string                 `json:"goal"`
	Version           int                    `json:"version"`
	Inputs            map[string]interface{} `json:"inputs"`
	Constraints       map[string]interface{} `json:"constraints"`
	Phase             RunPhase               `json:"phase"`
	CurrentTask       string                 `json:"currentTask,omitempty"`
	CostUSD           float64                `json:"costUsd"`
	FailureReason     string                 `json:"failureReason,omitempty"`
	CancelRequestedAt *time.Time             `json:"cancelRequestedAt,omitempty"`
	CancelEffectiveAt *time.Time             `json:"cancelEffectiveAt,omitempty"`
	Tasks             []*Task                `json:"tasks,omitempty"`
	CreatedAt         time.Time              `json:"-"`
	UpdatedAt         time.Time              `json:"-"`
}

type Approval struct {
	ID        int       `json:"-"`
	RunID     int       `json:"-"`
	TaskID    int       `json:"-"`
	Action    string    `json:"action"`
	Decision  Decision  `json:"decision"`
	Actor     string    `json:"actor"`
	CreatedAt time.Time `json:"createdAt"`
}

type Checkpoint struct {
	RunID     int                    `json:"runId"`
	TaskID    int                    `json:"taskId"`
	Step      string                 `json:"step"`
	State     map[string]interface{} `json:"state"`
	CreatedAt time.Time              `json:"createdAt"`
}

type DeadLetter struct {
	RunID     int       `json:"runId"`
	Reason    string    `json:"reason"`
	LastError string    `json:"lastError,omitempty"`
	Attempts  int       `json:"attempts"`
	FirstSeen time.Time `json:"firstSeen"`
	LastSeen  time.Time `json:"lastSeen"`
	CreatedAt time.Time `json:"createdAt"`
}

type ToolCall struct {
	OpID      string    `json:"opId"`
	TaskID    int       `json:"taskId"`
	ToolName  string    `json:"toolName"`
	Output    string    `json:"output"`
	CreatedAt time.Time `json:"createdAt"`
}

type PolicyDecision struct {
	Action string
	Reason string
}

type PolicyAudit struct {
	ID        int       `json:"id"`
	TenantID  string    `json:"tenantId"`
	RunID     int       `json:"runId"`
	TaskID    int       `json:"taskId"`
	Decision  string    `json:"decision"`
	RuleRef   string    `json:"ruleRef,omitempty"`
	InputHash string    `json:"inputHash,omitempty"`
	Actor     string    `json:"actor,omitempty"`
	CreatedAt time.Time `json:"createdAt"`
}

type RunEvent struct {
	ID        int                    `json:"id"`
	TenantID  string                 `json:"tenantId"`
	RunID     int                    `json:"runId"`
	TaskID    int                    `json:"taskId,omitempty"`
	Type      string                 `json:"type"`
	Payload   map[string]interface{} `json:"payload"`
	CreatedAt time.Time              `json:"createdAt"`
}
