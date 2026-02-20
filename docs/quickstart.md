# Quick Start Guide

This guide gets you from zero to a working Agent Orchestrator flow with both `curl` and `aoctl`.

## Prerequisites

1. Go 1.22+
2. Docker (optional, for Postgres/Redis and compose flow)
3. `curl`

## 1) Start API (In-Memory Mode)

From repo root:

```bash
API_KEY=dev-secret DEFAULT_TENANT=acme go run ./cmd/server
```

Server listens on `http://localhost:8000`.

Smoke check:

```bash
curl -s localhost:8000/healthz | jq
```

Expected:

```json
{"status":"ok"}
```

## 2) End-to-End Flow with `curl`

Set shared vars:

```bash
export AO_URL=http://localhost:8000
export AO_KEY=dev-secret
export AO_TENANT=acme
```

### 2.1 Create guardrail policy

```bash
curl -sX POST "$AO_URL/guardrail-policies" \
  -H 'content-type: application/json' \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" \
  -H 'X-Idempotency-Key: pol-1' \
  -d '{
    "name":"standard",
    "rules":[{"expr":"tool == '\''email-send'\''","action":"require_approval"}]
  }' | jq
```

### 2.2 Create agents (base + canary)

```bash
curl -sX POST "$AO_URL/agents" \
  -H 'content-type: application/json' \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" \
  -H 'X-Idempotency-Key: agent-base-1' \
  -d '{
    "name":"support-agent",
    "instructionsRef":"s3://agents/support-v1.md",
    "tools":["email-send"],
    "guardrailPolicyRef":"standard",
    "scheduling":{
      "requiredPool":"default",
      "maxConcurrentRuns":5,
      "cpuRequestMilli":200,
      "memoryRequestMb":256
    }
  }' | jq

curl -sX POST "$AO_URL/agents" \
  -H 'content-type: application/json' \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" \
  -H 'X-Idempotency-Key: agent-canary-1' \
  -d '{
    "name":"support-agent-v2",
    "instructionsRef":"s3://agents/support-v2.md",
    "tools":["email-send"],
    "guardrailPolicyRef":"standard"
  }' | jq
```

### 2.3 Configure canary rollout (10%)

```bash
curl -sX POST "$AO_URL/agents/support-agent/rollout" \
  -H 'content-type: application/json' \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" \
  -d '{
    "mode":"canary",
    "canaryRef":"support-agent-v2",
    "canaryWeight":10,
    "autoPromote":true,
    "autoRollback":true,
    "promoteStepPercent":10,
    "minRolloutSamples":10,
    "failureThreshold":0.2
  }' | jq
```

### 2.4 Create a run

```bash
curl -sX POST "$AO_URL/agent-runs" \
  -H 'content-type: application/json' \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" \
  -H 'X-Idempotency-Key: run-1' \
  -d '{
    "name":"run-1",
    "agentRef":"support-agent",
    "goal":"Send customer email update",
    "constraints":{"requireApprovalFor":["external_send"]}
  }' | jq
```

### 2.5 Inspect run status

```bash
curl -s "$AO_URL/agent-runs/run-1" \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" | jq
```

If run is in `WaitingApproval`, approve:

```bash
curl -sX POST "$AO_URL/agent-runs/run-1/approvals" \
  -H 'content-type: application/json' \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" \
  -d '{"decision":"approved","actor":"oncall"}' | jq
```

### 2.6 Read timeline events with pagination

```bash
curl -si "$AO_URL/agent-runs/run-1/events?limit=2" \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT"
```

Use returned `X-Next-Page-Token`:

```bash
curl -s "$AO_URL/agent-runs/run-1/events?pageToken=<TOKEN>" \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" | jq
```

### 2.7 DLQ operations

```bash
curl -s "$AO_URL/queue/dlq?limit=20" \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" | jq

curl -sX POST "$AO_URL/queue/dlq/<DLQ_ID>/replay" \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" | jq

curl -sX POST "$AO_URL/queue/dlq/<DLQ_ID>/discard" \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" | jq
```

## 3) Same Flow with `aoctl`

### 3.0 Create `aoctl` context (kubeconfig-style)

```bash
go run ./cmd/aoctl config set-context \
  --name local \
  --server "$AO_URL" \
  --api-key "$AO_KEY" \
  --tenant "$AO_TENANT"

go run ./cmd/aoctl config use-context --name local
go run ./cmd/aoctl config current
```

### 3.1 Health and list

```bash
go run ./cmd/aoctl --url "$AO_URL" --api-key "$AO_KEY" --tenant "$AO_TENANT" health
go run ./cmd/aoctl --url "$AO_URL" --api-key "$AO_KEY" --tenant "$AO_TENANT" agents list
```

### 3.2 Create run and inspect

```bash
go run ./cmd/aoctl --url "$AO_URL" --api-key "$AO_KEY" --tenant "$AO_TENANT" \
  runs create --name run-2 --agent-ref support-agent --goal "Send customer summary"

go run ./cmd/aoctl --url "$AO_URL" --api-key "$AO_KEY" --tenant "$AO_TENANT" \
  runs get --name run-2

go run ./cmd/aoctl --url "$AO_URL" --api-key "$AO_KEY" --tenant "$AO_TENANT" \
  runs events --name run-2 --limit 50
```

### 3.3 Rollout update

```bash
go run ./cmd/aoctl --url "$AO_URL" --api-key "$AO_KEY" --tenant "$AO_TENANT" \
  agents rollout --name support-agent --mode canary --canary-ref support-agent-v2 --canary-weight 25
```

### 3.4 Kubernetes-style apply for jobs

Create manifest:

```bash
cat > job-run-3.yaml <<'YAML'
apiVersion: ao/v1alpha1
kind: Job
metadata:
  name: run-3
  tenantId: acme
  annotations:
    ao.mchenetz/idempotency-key: run-3
spec:
  agentRef: support-agent
  goal: Send customer follow-up
  constraints:
    requireApprovalFor:
      - external_send
YAML
```

Apply:

```bash
go run ./cmd/aoctl --url "$AO_URL" --api-key "$AO_KEY" --tenant "$AO_TENANT" apply -f job-run-3.yaml
```

## 4) Postgres + Redis Mode

Start infra:

```bash
docker compose up -d postgres redis
```

Run migration:

```bash
export DATABASE_URL='postgres://orchestrator:orchestrator@localhost:5432/orchestrator?sslmode=disable'
go run ./cmd/migrate
```

Start API against Postgres + Redis:

```bash
API_KEY=dev-secret \
JWT_HS256_SECRET=dev-jwt-secret \
DEFAULT_TENANT=acme \
STORE_SNAPSHOT_PATH="$DATABASE_URL" \
REDIS_ADDR=localhost:6379 \
go run ./cmd/server
```

## 5) Full Docker Compose

```bash
docker compose up --build
```

Then hit:

```bash
curl -s http://localhost:8000/healthz | jq
```

## 5.1 Linux Always-On Service (systemd)

```bash
go build -o agent-orchestrator ./cmd/server
sudo ./deploy/systemd/install.sh ./agent-orchestrator
sudo cp ./deploy/systemd/ao-server.env.example /etc/ao/ao-server.env
sudo vi /etc/ao/ao-server.env
sudo systemctl daemon-reload
sudo systemctl enable --now ao-server
sudo systemctl status ao-server
```

## 6) Federation Examples

Lookup tenant owner shard:

```bash
curl -s "$AO_URL/federation/tenants/acme/owner" \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" | jq
```

Export/import tenant snapshot:

```bash
curl -s "$AO_URL/federation/tenants/acme/snapshot" \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" > snapshot.json

curl -sX POST "$AO_URL/federation/tenants/acme/replicate" \
  -H 'content-type: application/json' \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" \
  --data-binary @snapshot.json | jq
```

Activate temporary failover override:

```bash
curl -sX POST "$AO_URL/federation/tenants/acme/failover" \
  -H 'content-type: application/json' \
  -H "X-API-Key: $AO_KEY" \
  -H "X-Tenant-ID: $AO_TENANT" \
  -d '{"durationSeconds":600}' | jq
```

## 7) JWT Auth Example

If using JWT instead of API key, send:

```bash
curl -s "$AO_URL/agent-runs" \
  -H "Authorization: Bearer <JWT>" \
  -H "X-Tenant-ID: $AO_TENANT" | jq
```

Scope reference is in `/Users/mchenetz/git/ao/README.md`.

## 8) Troubleshooting

1. `401 invalid authentication`:
   - ensure `X-API-Key` or `Authorization: Bearer ...` is present and valid.
2. `403` on writes:
   - check RBAC scopes or admission webhook policy.
3. `409 tenant is owned by a different shard`:
   - request must hit the shard that owns this tenant (or use failover override).
4. `502 admission webhook unavailable`:
   - webhook is down/slow; verify `ADMISSION_WEBHOOK_URL` and timeout.
5. DLQ keeps growing:
   - inspect `/queue/dlq`, replay only after fixing underlying cause, see runbook: `/Users/mchenetz/git/ao/docs/runbooks/queue-lag.md`.
