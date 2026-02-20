package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type client struct {
	baseURL string
	apiKey  string
	jwt     string
	tenant  string
	timeout time.Duration
}

type aoConfig struct {
	APIVersion     string                   `yaml:"apiVersion" json:"apiVersion"`
	Kind           string                   `yaml:"kind" json:"kind"`
	CurrentContext string                   `yaml:"currentContext" json:"currentContext"`
	Contexts       map[string]contextConfig `yaml:"contexts" json:"contexts"`
}

type contextConfig struct {
	Server string `yaml:"server" json:"server"`
	APIKey string `yaml:"apiKey,omitempty" json:"apiKey,omitempty"`
	JWT    string `yaml:"jwt,omitempty" json:"jwt,omitempty"`
	Tenant string `yaml:"tenant,omitempty" json:"tenant,omitempty"`
}

func main() {
	cfg := client{
		baseURL: "http://localhost:8000",
		apiKey:  "",
		jwt:     "",
		tenant:  "default",
		timeout: 15 * time.Second,
	}
	configPath := defaultConfigPath()
	contextName := ""
	loadedCfg, _ := loadAOConfig(configPath)
	if loadedCfg != nil {
		applyContextToClient(loadedCfg, loadedCfg.CurrentContext, &cfg)
	}
	// Environment overrides config.
	cfg.baseURL = envOr("AO_BASE_URL", cfg.baseURL)
	cfg.apiKey = envOr("AO_API_KEY", cfg.apiKey)
	cfg.jwt = envOr("AO_JWT", cfg.jwt)
	cfg.tenant = envOr("AO_TENANT", cfg.tenant)

	global := flag.NewFlagSet("aoctl", flag.ExitOnError)
	global.StringVar(&configPath, "config", configPath, "ao config path")
	global.StringVar(&contextName, "context", contextName, "config context to use")
	global.StringVar(&cfg.baseURL, "url", cfg.baseURL, "API base URL")
	global.StringVar(&cfg.apiKey, "api-key", cfg.apiKey, "API key for X-API-Key")
	global.StringVar(&cfg.jwt, "jwt", cfg.jwt, "JWT bearer token")
	global.StringVar(&cfg.tenant, "tenant", cfg.tenant, "tenant id")
	timeoutSec := global.Int("timeout-sec", 15, "http timeout in seconds")
	global.Usage = usage
	_ = global.Parse(os.Args[1:])
	cfg.timeout = time.Duration(*timeoutSec) * time.Second
	if strings.TrimSpace(contextName) != "" {
		loadedCfg, err := loadAOConfig(configPath)
		if err != nil {
			fatalf("load config: %v", err)
		}
		applyContextToClient(loadedCfg, contextName, &cfg)
	}

	args := global.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	httpClient := &http.Client{Timeout: cfg.timeout}
	switch args[0] {
	case "health":
		handleHealth(httpClient, cfg)
	case "config":
		handleConfig(args[1:], configPath)
	case "apply":
		handleApply(httpClient, cfg, args[1:])
	case "agents":
		handleAgents(httpClient, cfg, args[1:])
	case "runs":
		handleRuns(httpClient, cfg, args[1:])
	case "queue":
		handleQueue(httpClient, cfg, args[1:])
	case "federation":
		handleFederation(httpClient, cfg, args[1:])
	default:
		fatalf("unknown command: %s", args[0])
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `aoctl - CLI for Agent Orchestrator

Global flags:
  --config
  --context
  --url
  --api-key
  --jwt
  --tenant
  --timeout-sec

Commands:
  health
  config view
  config current
  config set-context --name --server [--api-key] [--jwt] [--tenant]
  config use-context --name
  apply -f file.yaml
  agents list
  agents create --name --instructions-ref [--tools t1,t2] [--guardrail-ref name] [--memory-ref name]
               [--required-pool p] [--max-concurrent n] [--cpu-milli n] [--memory-mb n] [--priority n] [--anti-affinity key]
  agents rollout --name --mode none|canary|bluegreen [--canary-ref ref] [--canary-weight n] [--active-ref ref]
                [--auto-promote bool] [--auto-rollback bool] [--promote-step n] [--min-samples n] [--failure-threshold f]
  runs list
  runs get --name
  runs create --name --agent-ref --goal [--inputs-json '{}'] [--constraints-json '{}']
  runs approve --name --decision approved|rejected [--actor v] [--expected-run-version n] [--expected-task-version n]
  runs cancel --name [--expected-version n]
  runs retry --name --task-key key [--expected-run-version n] [--expected-task-version n]
  runs events --name [--limit n] [--cursor n] [--since ts] [--page-token token]
  queue dlq [--limit n] [--cursor s] [--since ts] [--page-token token]
  queue replay --id id
  queue discard --id id
  federation owner --tenant-id t
  federation snapshot --tenant-id t [--out file]
  federation replicate --tenant-id t --file snapshot.json
  federation failover --tenant-id t [--duration-sec n]
`)
}

func handleHealth(httpClient *http.Client, cfg client) {
	resp := mustRequest(httpClient, cfg, http.MethodGet, "/healthz", nil, "", "")
	printJSON(resp)
}

func handleConfig(args []string, configPath string) {
	if len(args) == 0 {
		fatalf("config subcommand required")
	}
	switch args[0] {
	case "view":
		cfg, err := loadAOConfig(configPath)
		if err != nil {
			fatalf("load config: %v", err)
		}
		printJSON(cfg)
	case "current":
		cfg, err := loadAOConfig(configPath)
		if err != nil {
			fatalf("load config: %v", err)
		}
		printJSON(map[string]interface{}{"currentContext": cfg.CurrentContext})
	case "set-context":
		fs := flag.NewFlagSet("config set-context", flag.ExitOnError)
		name := fs.String("name", "", "")
		server := fs.String("server", "", "")
		apiKey := fs.String("api-key", "", "")
		jwt := fs.String("jwt", "", "")
		tenant := fs.String("tenant", "", "")
		_ = fs.Parse(args[1:])
		require(*name, "name")
		require(*server, "server")
		cfg, _ := loadAOConfig(configPath)
		if cfg == nil {
			cfg = &aoConfig{APIVersion: "ao/v1", Kind: "Config", Contexts: map[string]contextConfig{}}
		}
		if cfg.Contexts == nil {
			cfg.Contexts = map[string]contextConfig{}
		}
		cfg.Contexts[*name] = contextConfig{
			Server: strings.TrimSpace(*server),
			APIKey: strings.TrimSpace(*apiKey),
			JWT:    strings.TrimSpace(*jwt),
			Tenant: strings.TrimSpace(*tenant),
		}
		if strings.TrimSpace(cfg.CurrentContext) == "" {
			cfg.CurrentContext = *name
		}
		saveAOConfig(configPath, cfg)
		printJSON(map[string]interface{}{"status": "ok", "context": *name, "path": configPath})
	case "use-context":
		fs := flag.NewFlagSet("config use-context", flag.ExitOnError)
		name := fs.String("name", "", "")
		_ = fs.Parse(args[1:])
		require(*name, "name")
		cfg, err := loadAOConfig(configPath)
		if err != nil {
			fatalf("load config: %v", err)
		}
		if _, ok := cfg.Contexts[*name]; !ok {
			fatalf("context not found: %s", *name)
		}
		cfg.CurrentContext = *name
		saveAOConfig(configPath, cfg)
		printJSON(map[string]interface{}{"status": "ok", "currentContext": *name, "path": configPath})
	default:
		fatalf("unknown config subcommand: %s", args[0])
	}
}

type manifestMeta struct {
	Name        string            `yaml:"name" json:"name"`
	TenantID    string            `yaml:"tenantId" json:"tenantId"`
	Annotations map[string]string `yaml:"annotations" json:"annotations"`
}

type jobSpec struct {
	AgentRef    string                 `yaml:"agentRef" json:"agentRef"`
	Goal        string                 `yaml:"goal" json:"goal"`
	Inputs      map[string]interface{} `yaml:"inputs" json:"inputs"`
	Constraints map[string]interface{} `yaml:"constraints" json:"constraints"`
}

type jobManifest struct {
	APIVersion string       `yaml:"apiVersion" json:"apiVersion"`
	Kind       string       `yaml:"kind" json:"kind"`
	Metadata   manifestMeta `yaml:"metadata" json:"metadata"`
	Spec       jobSpec      `yaml:"spec" json:"spec"`
}

func handleApply(httpClient *http.Client, cfg client, args []string) {
	fs := flag.NewFlagSet("apply", flag.ExitOnError)
	file := fs.String("f", "", "yaml manifest file path (or - for stdin)")
	_ = fs.Parse(args)
	if strings.TrimSpace(*file) == "" {
		fatalf("apply requires -f <file.yaml>")
	}
	raw := readManifestInput(*file)
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	applied := make([]map[string]interface{}, 0)
	for {
		var obj map[string]interface{}
		err := dec.Decode(&obj)
		if err == io.EOF {
			break
		}
		if err != nil {
			fatalf("decode yaml: %v", err)
		}
		if len(obj) == 0 {
			continue
		}
		kind := strings.ToLower(strings.TrimSpace(fmt.Sprintf("%v", obj["kind"])))
		switch kind {
		case "job", "agentrun":
			applied = append(applied, applyJobManifest(httpClient, cfg, obj))
		default:
			fatalf("unsupported kind in apply: %s (supported: Job, AgentRun)", kind)
		}
	}
	printJSON(map[string]interface{}{"count": len(applied), "applied": applied})
}

func applyJobManifest(httpClient *http.Client, cfg client, obj map[string]interface{}) map[string]interface{} {
	m := jobManifest{}
	raw := mustJSON(obj)
	if err := json.Unmarshal(raw, &m); err != nil {
		fatalf("decode job manifest: %v", err)
	}
	if strings.TrimSpace(m.Metadata.Name) == "" {
		fatalf("manifest.metadata.name is required")
	}
	if strings.TrimSpace(m.Spec.AgentRef) == "" {
		fatalf("manifest.spec.agentRef is required")
	}
	if strings.TrimSpace(m.Spec.Goal) == "" {
		fatalf("manifest.spec.goal is required")
	}

	tmpCfg := cfg
	if strings.TrimSpace(m.Metadata.TenantID) != "" {
		tmpCfg.tenant = strings.TrimSpace(m.Metadata.TenantID)
	}
	idempotency := ""
	if m.Metadata.Annotations != nil {
		idempotency = strings.TrimSpace(m.Metadata.Annotations["ao.mchenetz/idempotency-key"])
	}
	if idempotency == "" {
		idempotency = strings.TrimSuffix(filepath.Base(m.Metadata.Name), filepath.Ext(m.Metadata.Name))
	}
	body := map[string]interface{}{
		"name":        m.Metadata.Name,
		"agentRef":    m.Spec.AgentRef,
		"goal":        m.Spec.Goal,
		"inputs":      m.Spec.Inputs,
		"constraints": m.Spec.Constraints,
	}
	resp := mustRequest(httpClient, tmpCfg, http.MethodPost, "/agent-runs", body, idempotency, "")
	return map[string]interface{}{
		"kind":     coalesce(m.Kind, "Job"),
		"name":     m.Metadata.Name,
		"tenantId": tmpCfg.tenant,
		"result":   resp,
	}
}

func readManifestInput(path string) []byte {
	if strings.TrimSpace(path) == "-" {
		raw, err := io.ReadAll(os.Stdin)
		if err != nil {
			fatalf("read stdin: %v", err)
		}
		return raw
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		fatalf("read file %s: %v", path, err)
	}
	return raw
}

func handleAgents(httpClient *http.Client, cfg client, args []string) {
	if len(args) == 0 {
		fatalf("agents subcommand required")
	}
	switch args[0] {
	case "list":
		resp := mustRequest(httpClient, cfg, http.MethodGet, "/agents", nil, "", "")
		printJSON(resp)
	case "create":
		fs := flag.NewFlagSet("agents create", flag.ExitOnError)
		name := fs.String("name", "", "")
		instructionsRef := fs.String("instructions-ref", "", "")
		toolsCSV := fs.String("tools", "", "")
		guardrailRef := fs.String("guardrail-ref", "", "")
		memoryRef := fs.String("memory-ref", "", "")
		requiredPool := fs.String("required-pool", "", "")
		maxConcurrent := fs.Int("max-concurrent", 0, "")
		cpuMilli := fs.Int("cpu-milli", 0, "")
		memMB := fs.Int("memory-mb", 0, "")
		priority := fs.Int("priority", 0, "")
		antiAffinity := fs.String("anti-affinity", "", "")
		idempotency := fs.String("idempotency-key", "", "")
		_ = fs.Parse(args[1:])
		if *name == "" || *instructionsRef == "" {
			fatalf("name and instructions-ref are required")
		}
		body := map[string]interface{}{
			"name":            *name,
			"instructionsRef": *instructionsRef,
		}
		if strings.TrimSpace(*toolsCSV) != "" {
			body["tools"] = splitCSV(*toolsCSV)
		}
		if strings.TrimSpace(*guardrailRef) != "" {
			body["guardrailPolicyRef"] = *guardrailRef
		}
		if strings.TrimSpace(*memoryRef) != "" {
			body["memoryPolicyRef"] = *memoryRef
		}
		body["scheduling"] = map[string]interface{}{
			"requiredPool":      *requiredPool,
			"maxConcurrentRuns": *maxConcurrent,
			"cpuRequestMilli":   *cpuMilli,
			"memoryRequestMb":   *memMB,
			"priority":          *priority,
			"antiAffinityKey":   *antiAffinity,
		}
		resp := mustRequest(httpClient, cfg, http.MethodPost, "/agents", body, *idempotency, "")
		printJSON(resp)
	case "rollout":
		fs := flag.NewFlagSet("agents rollout", flag.ExitOnError)
		name := fs.String("name", "", "")
		mode := fs.String("mode", "none", "")
		canaryRef := fs.String("canary-ref", "", "")
		canaryWeight := fs.Int("canary-weight", 0, "")
		activeRef := fs.String("active-ref", "", "")
		autoPromote := fs.Bool("auto-promote", false, "")
		autoRollback := fs.Bool("auto-rollback", true, "")
		promoteStep := fs.Int("promote-step", 10, "")
		minSamples := fs.Int("min-samples", 10, "")
		failureThr := fs.Float64("failure-threshold", 0.2, "")
		idempotency := fs.String("idempotency-key", "", "")
		_ = fs.Parse(args[1:])
		if *name == "" {
			fatalf("name is required")
		}
		path := "/agents/" + url.PathEscape(*name) + "/rollout"
		body := map[string]interface{}{
			"mode":               *mode,
			"canaryRef":          *canaryRef,
			"canaryWeight":       *canaryWeight,
			"activeRef":          *activeRef,
			"autoPromote":        *autoPromote,
			"autoRollback":       *autoRollback,
			"promoteStepPercent": *promoteStep,
			"minRolloutSamples":  *minSamples,
			"failureThreshold":   *failureThr,
		}
		resp := mustRequest(httpClient, cfg, http.MethodPost, path, body, *idempotency, "")
		printJSON(resp)
	default:
		fatalf("unknown agents subcommand: %s", args[0])
	}
}

func handleRuns(httpClient *http.Client, cfg client, args []string) {
	if len(args) == 0 {
		fatalf("runs subcommand required")
	}
	switch args[0] {
	case "list":
		resp := mustRequest(httpClient, cfg, http.MethodGet, "/agent-runs", nil, "", "")
		printJSON(resp)
	case "get":
		fs := flag.NewFlagSet("runs get", flag.ExitOnError)
		name := fs.String("name", "", "")
		_ = fs.Parse(args[1:])
		require(*name, "name")
		resp := mustRequest(httpClient, cfg, http.MethodGet, "/agent-runs/"+url.PathEscape(*name), nil, "", "")
		printJSON(resp)
	case "create":
		fs := flag.NewFlagSet("runs create", flag.ExitOnError)
		name := fs.String("name", "", "")
		agentRef := fs.String("agent-ref", "", "")
		goal := fs.String("goal", "", "")
		inputsJSON := fs.String("inputs-json", "", "")
		constraintsJSON := fs.String("constraints-json", "", "")
		idempotency := fs.String("idempotency-key", "", "")
		_ = fs.Parse(args[1:])
		require(*name, "name")
		require(*agentRef, "agent-ref")
		require(*goal, "goal")
		body := map[string]interface{}{
			"name":     *name,
			"agentRef": *agentRef,
			"goal":     *goal,
		}
		if strings.TrimSpace(*inputsJSON) != "" {
			body["inputs"] = parseJSONMap(*inputsJSON)
		}
		if strings.TrimSpace(*constraintsJSON) != "" {
			body["constraints"] = parseJSONMap(*constraintsJSON)
		}
		resp := mustRequest(httpClient, cfg, http.MethodPost, "/agent-runs", body, *idempotency, "")
		printJSON(resp)
	case "approve":
		fs := flag.NewFlagSet("runs approve", flag.ExitOnError)
		name := fs.String("name", "", "")
		decision := fs.String("decision", "", "")
		actor := fs.String("actor", "", "")
		expRun := fs.Int("expected-run-version", 0, "")
		expTask := fs.Int("expected-task-version", 0, "")
		idempotency := fs.String("idempotency-key", "", "")
		_ = fs.Parse(args[1:])
		require(*name, "name")
		require(*decision, "decision")
		body := map[string]interface{}{
			"decision":            *decision,
			"actor":               *actor,
			"expectedRunVersion":  *expRun,
			"expectedTaskVersion": *expTask,
		}
		resp := mustRequest(httpClient, cfg, http.MethodPost, "/agent-runs/"+url.PathEscape(*name)+"/approvals", body, *idempotency, "")
		printJSON(resp)
	case "cancel":
		fs := flag.NewFlagSet("runs cancel", flag.ExitOnError)
		name := fs.String("name", "", "")
		expected := fs.Int("expected-version", 0, "")
		idempotency := fs.String("idempotency-key", "", "")
		_ = fs.Parse(args[1:])
		require(*name, "name")
		q := ""
		if *expected > 0 {
			q = "?expectedVersion=" + strconv.Itoa(*expected)
		}
		resp := mustRequest(httpClient, cfg, http.MethodPost, "/agent-runs/"+url.PathEscape(*name)+"/cancel"+q, map[string]interface{}{}, *idempotency, "")
		printJSON(resp)
	case "retry":
		fs := flag.NewFlagSet("runs retry", flag.ExitOnError)
		name := fs.String("name", "", "")
		taskKey := fs.String("task-key", "", "")
		expRun := fs.Int("expected-run-version", 0, "")
		expTask := fs.Int("expected-task-version", 0, "")
		idempotency := fs.String("idempotency-key", "", "")
		_ = fs.Parse(args[1:])
		require(*name, "name")
		require(*taskKey, "task-key")
		body := map[string]interface{}{
			"taskKey":             *taskKey,
			"expectedRunVersion":  *expRun,
			"expectedTaskVersion": *expTask,
		}
		resp := mustRequest(httpClient, cfg, http.MethodPost, "/agent-runs/"+url.PathEscape(*name)+"/retry-task", body, *idempotency, "")
		printJSON(resp)
	case "events":
		fs := flag.NewFlagSet("runs events", flag.ExitOnError)
		name := fs.String("name", "", "")
		limit := fs.Int("limit", 0, "")
		cursor := fs.Int("cursor", 0, "")
		since := fs.String("since", "", "")
		pageToken := fs.String("page-token", "", "")
		_ = fs.Parse(args[1:])
		require(*name, "name")
		q := url.Values{}
		if *limit > 0 {
			q.Set("limit", strconv.Itoa(*limit))
		}
		if *cursor > 0 {
			q.Set("cursor", strconv.Itoa(*cursor))
		}
		if strings.TrimSpace(*since) != "" {
			q.Set("since", *since)
		}
		if strings.TrimSpace(*pageToken) != "" {
			q.Set("pageToken", *pageToken)
		}
		path := "/agent-runs/" + url.PathEscape(*name) + "/events"
		if len(q) > 0 {
			path += "?" + q.Encode()
		}
		resp := mustRequest(httpClient, cfg, http.MethodGet, path, nil, "", "")
		printJSON(resp)
	default:
		fatalf("unknown runs subcommand: %s", args[0])
	}
}

func handleQueue(httpClient *http.Client, cfg client, args []string) {
	if len(args) == 0 {
		fatalf("queue subcommand required")
	}
	switch args[0] {
	case "dlq":
		fs := flag.NewFlagSet("queue dlq", flag.ExitOnError)
		limit := fs.Int("limit", 0, "")
		cursor := fs.String("cursor", "", "")
		since := fs.String("since", "", "")
		pageToken := fs.String("page-token", "", "")
		_ = fs.Parse(args[1:])
		q := url.Values{}
		if *limit > 0 {
			q.Set("limit", strconv.Itoa(*limit))
		}
		if strings.TrimSpace(*cursor) != "" {
			q.Set("cursor", *cursor)
		}
		if strings.TrimSpace(*since) != "" {
			q.Set("since", *since)
		}
		if strings.TrimSpace(*pageToken) != "" {
			q.Set("pageToken", *pageToken)
		}
		path := "/queue/dlq"
		if len(q) > 0 {
			path += "?" + q.Encode()
		}
		resp := mustRequest(httpClient, cfg, http.MethodGet, path, nil, "", "")
		printJSON(resp)
	case "replay":
		fs := flag.NewFlagSet("queue replay", flag.ExitOnError)
		id := fs.String("id", "", "")
		_ = fs.Parse(args[1:])
		require(*id, "id")
		resp := mustRequest(httpClient, cfg, http.MethodPost, "/queue/dlq/"+url.PathEscape(*id)+"/replay", map[string]interface{}{}, "", "")
		printJSON(resp)
	case "discard":
		fs := flag.NewFlagSet("queue discard", flag.ExitOnError)
		id := fs.String("id", "", "")
		_ = fs.Parse(args[1:])
		require(*id, "id")
		resp := mustRequest(httpClient, cfg, http.MethodPost, "/queue/dlq/"+url.PathEscape(*id)+"/discard", map[string]interface{}{}, "", "")
		printJSON(resp)
	default:
		fatalf("unknown queue subcommand: %s", args[0])
	}
}

func handleFederation(httpClient *http.Client, cfg client, args []string) {
	if len(args) == 0 {
		fatalf("federation subcommand required")
	}
	switch args[0] {
	case "owner":
		fs := flag.NewFlagSet("federation owner", flag.ExitOnError)
		tenantID := fs.String("tenant-id", "", "")
		_ = fs.Parse(args[1:])
		require(*tenantID, "tenant-id")
		resp := mustRequest(httpClient, cfg, http.MethodGet, "/federation/tenants/"+url.PathEscape(*tenantID)+"/owner", nil, "", "")
		printJSON(resp)
	case "snapshot":
		fs := flag.NewFlagSet("federation snapshot", flag.ExitOnError)
		tenantID := fs.String("tenant-id", "", "")
		out := fs.String("out", "", "optional output file")
		_ = fs.Parse(args[1:])
		require(*tenantID, "tenant-id")
		resp := mustRequest(httpClient, cfg, http.MethodGet, "/federation/tenants/"+url.PathEscape(*tenantID)+"/snapshot", nil, "", "")
		if strings.TrimSpace(*out) != "" {
			data := mustJSON(resp)
			if err := os.WriteFile(*out, data, 0o644); err != nil {
				fatalf("write snapshot file: %v", err)
			}
			fmt.Printf("wrote snapshot to %s\n", *out)
			return
		}
		printJSON(resp)
	case "replicate":
		fs := flag.NewFlagSet("federation replicate", flag.ExitOnError)
		tenantID := fs.String("tenant-id", "", "")
		file := fs.String("file", "", "")
		_ = fs.Parse(args[1:])
		require(*tenantID, "tenant-id")
		require(*file, "file")
		raw, err := os.ReadFile(*file)
		if err != nil {
			fatalf("read snapshot file: %v", err)
		}
		var body map[string]interface{}
		if err := json.Unmarshal(raw, &body); err != nil {
			fatalf("invalid snapshot json: %v", err)
		}
		resp := mustRequest(httpClient, cfg, http.MethodPost, "/federation/tenants/"+url.PathEscape(*tenantID)+"/replicate", body, "", "")
		printJSON(resp)
	case "failover":
		fs := flag.NewFlagSet("federation failover", flag.ExitOnError)
		tenantID := fs.String("tenant-id", "", "")
		dur := fs.Int("duration-sec", 600, "")
		_ = fs.Parse(args[1:])
		require(*tenantID, "tenant-id")
		body := map[string]interface{}{"durationSeconds": *dur}
		resp := mustRequest(httpClient, cfg, http.MethodPost, "/federation/tenants/"+url.PathEscape(*tenantID)+"/failover", body, "", "")
		printJSON(resp)
	default:
		fatalf("unknown federation subcommand: %s", args[0])
	}
}

func mustRequest(httpClient *http.Client, cfg client, method, path string, body interface{}, idempotencyKey string, contentType string) interface{} {
	fullURL := strings.TrimRight(cfg.baseURL, "/") + path
	var bodyReader io.Reader
	if body != nil {
		data := mustJSON(body)
		bodyReader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, fullURL, bodyReader)
	if err != nil {
		fatalf("build request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if strings.TrimSpace(cfg.apiKey) != "" {
		req.Header.Set("X-API-Key", cfg.apiKey)
	}
	if strings.TrimSpace(cfg.jwt) != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.jwt)
	}
	if strings.TrimSpace(cfg.tenant) != "" {
		req.Header.Set("X-Tenant-ID", cfg.tenant)
	}
	if strings.TrimSpace(idempotencyKey) != "" {
		req.Header.Set("X-Idempotency-Key", idempotencyKey)
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if len(raw) == 0 {
			fatalf("HTTP %d", resp.StatusCode)
		}
		fatalf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if len(raw) == 0 {
		return map[string]interface{}{}
	}
	var payload interface{}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return map[string]interface{}{"raw": string(raw)}
	}
	return payload
}

func mustJSON(v interface{}) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		fatalf("json encode: %v", err)
	}
	return data
}

func printJSON(v interface{}) {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		fatalf("json encode output: %v", err)
	}
	_, _ = fmt.Println(string(data))
}

func splitCSV(v string) []string {
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseJSONMap(raw string) map[string]interface{} {
	out := map[string]interface{}{}
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		fatalf("invalid json map: %v", err)
	}
	return out
}

func require(v string, name string) {
	if strings.TrimSpace(v) == "" {
		fatalf("%s is required", name)
	}
}

func fatalf(format string, args ...interface{}) {
	_, _ = fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

func envOr(k, fallback string) string {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return fallback
	}
	return v
}

func defaultConfigPath() string {
	if v := strings.TrimSpace(os.Getenv("AO_CONFIG")); v != "" {
		return v
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ".ao/config.yaml"
	}
	return filepath.Join(home, ".ao", "config.yaml")
}

func loadAOConfig(path string) (*aoConfig, error) {
	cfg := &aoConfig{
		APIVersion:     "ao/v1",
		Kind:           "Config",
		CurrentContext: "",
		Contexts:       map[string]contextConfig{},
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, nil
		}
		return nil, err
	}
	if err := yaml.Unmarshal(raw, cfg); err != nil {
		return nil, err
	}
	if cfg.Contexts == nil {
		cfg.Contexts = map[string]contextConfig{}
	}
	return cfg, nil
}

func saveAOConfig(path string, cfg *aoConfig) {
	if cfg == nil {
		fatalf("nil config")
	}
	if cfg.APIVersion == "" {
		cfg.APIVersion = "ao/v1"
	}
	if cfg.Kind == "" {
		cfg.Kind = "Config"
	}
	if cfg.Contexts == nil {
		cfg.Contexts = map[string]contextConfig{}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		fatalf("mkdir config dir: %v", err)
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		fatalf("encode config: %v", err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		fatalf("write config: %v", err)
	}
}

func applyContextToClient(cfg *aoConfig, ctxName string, c *client) {
	if cfg == nil || c == nil {
		return
	}
	name := strings.TrimSpace(ctxName)
	if name == "" {
		name = strings.TrimSpace(cfg.CurrentContext)
	}
	if name == "" {
		return
	}
	ctx, ok := cfg.Contexts[name]
	if !ok {
		return
	}
	if strings.TrimSpace(ctx.Server) != "" {
		c.baseURL = strings.TrimSpace(ctx.Server)
	}
	if strings.TrimSpace(ctx.APIKey) != "" {
		c.apiKey = strings.TrimSpace(ctx.APIKey)
	}
	if strings.TrimSpace(ctx.JWT) != "" {
		c.jwt = strings.TrimSpace(ctx.JWT)
	}
	if strings.TrimSpace(ctx.Tenant) != "" {
		c.tenant = strings.TrimSpace(ctx.Tenant)
	}
}

func coalesce(v string, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}
