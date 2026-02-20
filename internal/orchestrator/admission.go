package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"
)

type admissionRequest struct {
	TenantID string      `json:"tenantId"`
	Subject  string      `json:"subject,omitempty"`
	Method   string      `json:"method"`
	Path     string      `json:"path"`
	Body     interface{} `json:"body,omitempty"`
}

type admissionResponse struct {
	Allowed bool   `json:"allowed"`
	Reason  string `json:"reason,omitempty"`
}

func (s *Server) admissionMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AdmissionWebhookURL == "" {
			next.ServeHTTP(w, r)
			return
		}
		if r.Method != http.MethodPost && r.Method != http.MethodPut && r.Method != http.MethodPatch && r.Method != http.MethodDelete {
			next.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/healthz" || r.URL.Path == "/metrics" || r.URL.Path == "/openapi.yaml" {
			next.ServeHTTP(w, r)
			return
		}
		rawBody, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		r.Body = io.NopCloser(bytes.NewReader(rawBody))

		req := admissionRequest{
			TenantID: s.tenantID(r),
			Method:   r.Method,
			Path:     r.URL.Path,
		}
		if sub, ok := r.Context().Value(subjectContextKey).(string); ok {
			req.Subject = sub
		}
		if len(rawBody) > 0 && strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "application/json") {
			var body interface{}
			if json.Unmarshal(rawBody, &body) == nil {
				req.Body = body
			}
		}
		timeout := s.cfg.AdmissionTimeout
		if timeout <= 0 {
			timeout = 2 * time.Second
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		allowed, reason, err := s.callAdmission(ctx, req)
		if err != nil {
			writeErr(w, http.StatusBadGateway, "admission webhook unavailable")
			return
		}
		if !allowed {
			msg := strings.TrimSpace(reason)
			if msg == "" {
				msg = "admission denied"
			}
			writeErr(w, http.StatusForbidden, msg)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) callAdmission(ctx context.Context, req admissionRequest) (bool, string, error) {
	data, _ := json.Marshal(req)
	httpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.AdmissionWebhookURL, bytes.NewReader(data))
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return false, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, "", io.ErrUnexpectedEOF
	}
	var out admissionResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return false, "", err
	}
	if !out.Allowed {
		return false, out.Reason, nil
	}
	return true, "", nil
}
