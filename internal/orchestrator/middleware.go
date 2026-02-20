package orchestrator

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/golang-jwt/jwt/v5"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/time/rate"
)

type Config struct {
	APIKey                 string
	JWTSecret              string
	DefaultTenant          string
	RateLimitRPS           float64
	RateLimitBurst         int
	AdmissionWebhookURL    string
	AdmissionTimeout       time.Duration
	PaginationTokenSecrets []string
	ShardIndex             int
	ShardTotal             int
	ClusterID              string
	PoolCPUCapMilli        map[string]int
	PoolMemoryCapMB        map[string]int
	AllowFailoverOverride  bool
}

type contextKey string

const tenantContextKey contextKey = "tenant_id"
const scopeContextKey contextKey = "scopes"
const subjectContextKey contextKey = "subject"

type statusRecorder struct {
	http.ResponseWriter
	status int
	body   *bytes.Buffer
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if r.body != nil {
		_, _ = r.body.Write(p)
	}
	return r.ResponseWriter.Write(p)
}

type ipLimiter struct {
	mu       sync.Mutex
	limiters map[string]*rate.Limiter
	rps      rate.Limit
	burst    int
}

type idempotencyEntry struct {
	status int
	body   []byte
}

type idempotencyCache struct {
	mu      sync.Mutex
	entries map[string]idempotencyEntry
}

func newIdempotencyCache() *idempotencyCache {
	return &idempotencyCache{entries: map[string]idempotencyEntry{}}
}

func newIPLimiter(rps float64, burst int) *ipLimiter {
	return &ipLimiter{
		limiters: map[string]*rate.Limiter{},
		rps:      rate.Limit(rps),
		burst:    burst,
	}
}

func (l *ipLimiter) allow(ip string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	limiter, ok := l.limiters[ip]
	if !ok {
		limiter = rate.NewLimiter(l.rps, l.burst)
		l.limiters[ip] = limiter
	}
	return limiter.Allow()
}

func clientIP(r *http.Request) string {
	xff := r.Header.Get("X-Forwarded-For")
	if xff != "" {
		parts := strings.Split(xff, ",")
		if len(parts) > 0 {
			return strings.TrimSpace(parts[0])
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || r.URL.Path == "/metrics" || r.URL.Path == "/openapi.yaml" {
			next.ServeHTTP(w, r)
			return
		}
		if s.cfg.APIKey == "" && s.cfg.JWTSecret == "" {
			next.ServeHTTP(w, r)
			return
		}

		authz := r.Header.Get("Authorization")
		if s.cfg.JWTSecret != "" && strings.HasPrefix(authz, "Bearer ") {
			tokenStr := strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
			claims := jwt.MapClaims{}
			token, err := jwt.ParseWithClaims(tokenStr, claims, func(token *jwt.Token) (interface{}, error) {
				if token.Method.Alg() != jwt.SigningMethodHS256.Alg() {
					return nil, errors.New("unexpected signing method")
				}
				return []byte(s.cfg.JWTSecret), nil
			})
			if err == nil && token != nil && token.Valid {
				tenant := ""
				if v, ok := claims["tenant_id"].(string); ok {
					tenant = v
				}
				if tenant == "" {
					if v, ok := claims["tid"].(string); ok {
						tenant = v
					}
				}
				if tenant != "" {
					ctx := context.WithValue(r.Context(), tenantContextKey, tenant)
					ctx = context.WithValue(ctx, scopeContextKey, extractScopes(claims))
					if sub, ok := claims["sub"].(string); ok && sub != "" {
						ctx = context.WithValue(ctx, subjectContextKey, sub)
					}
					next.ServeHTTP(w, r.WithContext(ctx))
					return
				}
				ctx := context.WithValue(r.Context(), scopeContextKey, extractScopes(claims))
				if sub, ok := claims["sub"].(string); ok && sub != "" {
					ctx = context.WithValue(ctx, subjectContextKey, sub)
				}
				next.ServeHTTP(w, r.WithContext(ctx))
				return
			}
		}

		if s.cfg.APIKey != "" && r.Header.Get("X-API-Key") == s.cfg.APIKey {
			ctx := context.WithValue(r.Context(), scopeContextKey, []string{"admin"})
			ctx = context.WithValue(ctx, subjectContextKey, "api-key")
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		writeErr(w, http.StatusUnauthorized, "invalid authentication")
	})
}

func (s *Server) rbacMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.APIKey == "" && s.cfg.JWTSecret == "" {
			next.ServeHTTP(w, r)
			return
		}
		required := requiredScopeFor(r.Method, r.URL.Path)
		if required == "" {
			next.ServeHTTP(w, r)
			return
		}
		scopes, _ := r.Context().Value(scopeContextKey).([]string)
		if hasScope(scopes, "admin") || hasScope(scopes, required) {
			next.ServeHTTP(w, r)
			return
		}
		writeErr(w, http.StatusForbidden, "insufficient scope")
	})
}

func (s *Server) rateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.limiter == nil {
			next.ServeHTTP(w, r)
			return
		}
		if !s.limiter.allow(clientIP(r)) {
			writeErr(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) observabilityMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ctx, span := withSpan(r.Context(), "http.request", attribute.String("http.method", r.Method), attribute.String("http.path", r.URL.Path))
		defer span.End()
		r = r.WithContext(ctx)
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK, body: bytes.NewBuffer(nil)}
		next.ServeHTTP(rec, r)
		dur := time.Since(start)
		pathLabel := r.URL.Path
		if rc := chi.RouteContext(r.Context()); rc != nil {
			if rp := strings.TrimSpace(rc.RoutePattern()); rp != "" {
				pathLabel = rp
			}
		}
		s.metrics.Record(r.Method+" "+pathLabel, rec.status, dur)
		log.Printf("method=%s path=%s status=%d duration_ms=%d", r.Method, pathLabel, rec.status, dur.Milliseconds())
		span.SetAttributes(attribute.Int("http.status_code", rec.status), attribute.Int64("http.duration_ms", dur.Milliseconds()))
	})
}

func (s *Server) idempotencyMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost && r.Method != http.MethodPut && r.Method != http.MethodPatch {
			next.ServeHTTP(w, r)
			return
		}
		key := strings.TrimSpace(r.Header.Get("X-Idempotency-Key"))
		if key == "" || s.idem == nil {
			next.ServeHTTP(w, r)
			return
		}
		tenant := s.cfg.DefaultTenant
		if v, ok := r.Context().Value(tenantContextKey).(string); ok && strings.TrimSpace(v) != "" {
			tenant = v
		} else if h := strings.TrimSpace(r.Header.Get("X-Tenant-ID")); h != "" {
			tenant = h
		}
		cacheKey := tenant + "|" + r.Method + "|" + r.URL.Path + "|" + key

		s.idem.mu.Lock()
		entry, found := s.idem.entries[cacheKey]
		s.idem.mu.Unlock()
		if found {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Idempotent-Replay", "true")
			w.WriteHeader(entry.status)
			_, _ = w.Write(entry.body)
			return
		}

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK, body: bytes.NewBuffer(nil)}
		next.ServeHTTP(rec, r)

		if rec.status >= 200 && rec.status < 300 {
			s.idem.mu.Lock()
			s.idem.entries[cacheKey] = idempotencyEntry{status: rec.status, body: append([]byte(nil), rec.body.Bytes()...)}
			s.idem.mu.Unlock()
		}
	})
}

func requiredScopeFor(method, path string) string {
	if path == "/healthz" || path == "/metrics" || path == "/openapi.yaml" {
		return ""
	}
	if strings.HasPrefix(path, "/policy-audits") && method == http.MethodGet {
		return "policy:audit:read"
	}
	if strings.HasPrefix(path, "/federation/") {
		return "admin"
	}
	if strings.HasPrefix(path, "/queue/dlq") && method == http.MethodGet {
		return "queue:dlq:read"
	}
	if strings.HasPrefix(path, "/queue/dlq") && method == http.MethodPost {
		return "queue:dlq:write"
	}
	if strings.HasPrefix(path, "/agents") && method == http.MethodGet {
		return "config:read"
	}
	if strings.HasPrefix(path, "/tools") && method == http.MethodGet {
		return "config:read"
	}
	if strings.HasPrefix(path, "/guardrail-policies") && method == http.MethodGet {
		return "policy:read"
	}
	if strings.HasPrefix(path, "/memory-policies") && method == http.MethodGet {
		return "policy:read"
	}
	if strings.HasSuffix(path, "/events") && method == http.MethodGet {
		return "runs:read"
	}
	if method == http.MethodGet {
		return "runs:read"
	}
	if strings.HasPrefix(path, "/agent-runs") && method == http.MethodPost {
		if strings.HasSuffix(path, "/cancel") {
			return "runs:cancel"
		}
		if strings.HasSuffix(path, "/retry-task") {
			return "runs:retry"
		}
		if strings.HasSuffix(path, "/replay") {
			return "runs:replay"
		}
		if strings.Contains(path, "/approvals") {
			return "runs:approve"
		}
		return "runs:write"
	}
	if strings.HasPrefix(path, "/guardrail-policies") {
		return "policy:write"
	}
	if strings.HasPrefix(path, "/memory-policies") {
		return "policy:write"
	}
	if strings.HasPrefix(path, "/agents") || strings.HasPrefix(path, "/tools") {
		return "config:write"
	}
	return ""
}

func hasScope(scopes []string, target string) bool {
	for _, s := range scopes {
		if s == target {
			return true
		}
	}
	return false
}

func extractScopes(claims jwt.MapClaims) []string {
	out := make([]string, 0)
	if raw, ok := claims["scope"].(string); ok {
		for _, p := range strings.Split(raw, " ") {
			p = strings.TrimSpace(p)
			if p != "" {
				out = append(out, p)
			}
		}
	}
	if raw, ok := claims["scopes"].([]interface{}); ok {
		for _, v := range raw {
			if s, ok := v.(string); ok && s != "" {
				out = append(out, s)
			}
		}
	}
	if raw, ok := claims["role"].(string); ok && raw == "admin" {
		out = append(out, "admin")
	}
	return out
}
