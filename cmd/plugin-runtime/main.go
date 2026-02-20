package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/mchenetz/ao/internal/pluginruntime"
	"gopkg.in/yaml.v3"
)

type runtimeConfig struct {
	Version string         `yaml:"version"`
	Plugins []pluginConfig `yaml:"plugins"`
}

type pluginConfig struct {
	Name      string            `yaml:"name"`
	Type      string            `yaml:"type"` // http | command
	Endpoint  string            `yaml:"endpoint,omitempty"`
	Method    string            `yaml:"method,omitempty"`
	Command   string            `yaml:"command,omitempty"`
	Args      []string          `yaml:"args,omitempty"`
	Headers   map[string]string `yaml:"headers,omitempty"`
	TimeoutMS int               `yaml:"timeoutMs,omitempty"`
}

func main() {
	addr := envOr("PLUGIN_RUNTIME_ADDR", ":9000")
	apiKey := strings.TrimSpace(os.Getenv("PLUGIN_RUNTIME_API_KEY"))
	cfgPath := envOr("PLUGIN_RUNTIME_CONFIG", "./plugins.yaml")

	cfg, err := loadConfig(cfgPath)
	if err != nil {
		log.Fatalf("load runtime config: %v", err)
	}
	reg := map[string]pluginConfig{}
	for _, p := range cfg.Plugins {
		name := strings.TrimSpace(p.Name)
		if name == "" {
			continue
		}
		reg[name] = p
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]interface{}{"status": "ok", "plugins": len(reg)})
	})
	mux.HandleFunc("/v1/execute", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		if apiKey != "" && strings.TrimSpace(r.Header.Get("X-Plugin-Key")) != apiKey {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid plugin runtime key"})
			return
		}
		var req pluginruntime.ExecuteRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload"})
			return
		}
		p, ok := reg[req.ToolName]
		if !ok {
			writeJSON(w, http.StatusNotFound, pluginruntime.ExecuteResponse{Error: "plugin not found: " + req.ToolName})
			return
		}
		start := time.Now()
		out, retryable, err := executePlugin(r.Context(), p, req)
		dur := time.Since(start).Milliseconds()
		if err != nil {
			code := http.StatusBadGateway
			if errors.Is(err, context.DeadlineExceeded) {
				code = http.StatusGatewayTimeout
			}
			writeJSON(w, code, pluginruntime.ExecuteResponse{Error: err.Error(), Retryable: retryable, DurationMS: dur})
			return
		}
		writeJSON(w, http.StatusOK, pluginruntime.ExecuteResponse{Output: out, DurationMS: dur})
	})

	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("plugin runtime listening on %s with %d plugins", addr, len(reg))
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("plugin runtime error: %v", err)
	}
}

func executePlugin(ctx context.Context, p pluginConfig, req pluginruntime.ExecuteRequest) (string, bool, error) {
	timeoutMS := req.TimeoutMS
	if timeoutMS <= 0 {
		timeoutMS = p.TimeoutMS
	}
	if timeoutMS <= 0 {
		timeoutMS = 15000
	}
	callCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMS)*time.Millisecond)
	defer cancel()

	switch strings.ToLower(strings.TrimSpace(p.Type)) {
	case "http":
		endpoint := strings.TrimSpace(req.Endpoint)
		if endpoint == "" {
			endpoint = strings.TrimSpace(p.Endpoint)
		}
		if endpoint == "" {
			return "", false, errors.New("plugin endpoint missing")
		}
		method := strings.ToUpper(strings.TrimSpace(p.Method))
		if method == "" {
			method = http.MethodPost
		}
		body := map[string]interface{}{
			"tenantId": req.TenantID,
			"toolName": req.ToolName,
			"opId":     req.OpID,
			"prompt":   req.Prompt,
			"input":    req.Input,
		}
		data, _ := json.Marshal(body)
		httpReq, _ := http.NewRequestWithContext(callCtx, method, endpoint, bytes.NewReader(data))
		httpReq.Header.Set("Content-Type", "application/json")
		for k, v := range p.Headers {
			httpReq.Header.Set(k, v)
		}
		if strings.TrimSpace(req.AuthRef) != "" && strings.HasPrefix(req.AuthRef, "bearer:") {
			httpReq.Header.Set("Authorization", "Bearer "+strings.TrimPrefix(req.AuthRef, "bearer:"))
		}
		resp, err := http.DefaultClient.Do(httpReq)
		if err != nil {
			return "", true, err
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode >= 500 {
			return "", true, errors.New(strings.TrimSpace(string(raw)))
		}
		if resp.StatusCode >= 400 {
			return "", false, errors.New(strings.TrimSpace(string(raw)))
		}
		return strings.TrimSpace(string(raw)), false, nil
	case "command":
		if strings.TrimSpace(p.Command) == "" {
			return "", false, errors.New("plugin command missing")
		}
		cmd := exec.CommandContext(callCtx, p.Command, p.Args...)
		inp := map[string]interface{}{
			"tenantId": req.TenantID,
			"toolName": req.ToolName,
			"opId":     req.OpID,
			"prompt":   req.Prompt,
			"input":    req.Input,
		}
		data, _ := json.Marshal(inp)
		cmd.Stdin = bytes.NewReader(data)
		raw, err := cmd.Output()
		if err != nil {
			if errors.Is(callCtx.Err(), context.DeadlineExceeded) {
				return "", true, callCtx.Err()
			}
			return "", false, err
		}
		return strings.TrimSpace(string(raw)), false, nil
	default:
		return "", false, errors.New("unsupported plugin type: " + p.Type)
	}
}

func loadConfig(path string) (runtimeConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return runtimeConfig{}, err
	}
	cfg := runtimeConfig{}
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return runtimeConfig{}, err
	}
	return cfg, nil
}

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func envOr(k, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return fallback
}
