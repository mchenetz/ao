package pluginruntime

type ExecuteRequest struct {
	TenantID  string                 `json:"tenantId"`
	ToolName  string                 `json:"toolName"`
	OpID      string                 `json:"opId"`
	Prompt    string                 `json:"prompt"`
	Input     map[string]interface{} `json:"input,omitempty"`
	TimeoutMS int                    `json:"timeoutMs,omitempty"`
	AuthRef   string                 `json:"authRef,omitempty"`
	Endpoint  string                 `json:"endpoint,omitempty"`
}

type ExecuteResponse struct {
	Output     string                 `json:"output"`
	Retryable  bool                   `json:"retryable,omitempty"`
	Metadata   map[string]interface{} `json:"metadata,omitempty"`
	DurationMS int64                  `json:"durationMs,omitempty"`
	Error      string                 `json:"error,omitempty"`
}
