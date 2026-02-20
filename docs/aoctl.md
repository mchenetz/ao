# `aoctl` CLI Documentation

`aoctl` is the command-line client for this orchestrator.

Source:
- `/Users/mchenetz/git/ao/cmd/aoctl/main.go`

## Install / Run

Run directly:

```bash
go run ./cmd/aoctl --help
```

Build binary:

```bash
go build -o aoctl ./cmd/aoctl
./aoctl --help
```

## Authentication and Defaults

Global flags:
- `--url` API base URL (default: `http://localhost:8000`)
- `--api-key` value for `X-API-Key`
- `--jwt` bearer token
- `--tenant` value for `X-Tenant-ID`
- `--timeout-sec` HTTP timeout seconds (default: `15`)

Environment variable defaults:
- `AO_BASE_URL`
- `AO_API_KEY`
- `AO_JWT`
- `AO_TENANT`
- `AO_CONFIG` (default config file path)

## Kubeconfig-Equivalent (`~/.ao/config.yaml`)

`aoctl` supports a config file similar to kubeconfig contexts.

Default path:
- `~/.ao/config.yaml`

Override path:
- `--config /path/to/config.yaml`
- or env `AO_CONFIG=/path/to/config.yaml`

Select context:
- `--context <name>`

Example config:

```yaml
apiVersion: ao/v1
kind: Config
currentContext: local
contexts:
  local:
    server: http://localhost:8000
    apiKey: dev-secret
    tenant: acme
  staging:
    server: https://ao-staging.example.com
    jwt: eyJ...
    tenant: acme
```

Manage config with CLI:

```bash
go run ./cmd/aoctl config set-context --name local --server http://localhost:8000 --api-key dev-secret --tenant acme
go run ./cmd/aoctl config use-context --name local
go run ./cmd/aoctl config current
go run ./cmd/aoctl config view
```

Example shell setup:

```bash
export AO_BASE_URL=http://localhost:8000
export AO_API_KEY=dev-secret
export AO_TENANT=acme
```

Then run without repeating flags:

```bash
go run ./cmd/aoctl health
```

## Command Reference

## `health`

```bash
go run ./cmd/aoctl health
```

## `apply` (Kubernetes-style manifests)

Apply a manifest file:

```bash
go run ./cmd/aoctl apply -f ./job.yaml
```

Apply from stdin:

```bash
cat job.yaml | go run ./cmd/aoctl apply -f -
```

Supported kinds:
- `Job`
- `AgentRun`

Example `job.yaml`:

```yaml
apiVersion: ao/v1alpha1
kind: Job
metadata:
  name: run-support-1001
  tenantId: acme
  annotations:
    ao.mchenetz/idempotency-key: run-support-1001
spec:
  agentRef: support-agent
  goal: Send a customer status update
  inputs:
    customerId: c-123
  constraints:
    requireApprovalFor:
      - external_send
```

## `agents`

### List agents

```bash
go run ./cmd/aoctl agents list
```

### Create agent

```bash
go run ./cmd/aoctl agents create \
  --name support-agent \
  --instructions-ref s3://agents/support-v1.md \
  --tools email-send,safe-read \
  --guardrail-ref standard \
  --memory-ref default-memory \
  --required-pool default \
  --max-concurrent 5 \
  --cpu-milli 250 \
  --memory-mb 256 \
  --priority 10 \
  --anti-affinity support-group \
  --idempotency-key agent-support-1
```

### Update rollout

Canary:

```bash
go run ./cmd/aoctl agents rollout \
  --name support-agent \
  --mode canary \
  --canary-ref support-agent-v2 \
  --canary-weight 10 \
  --auto-promote=true \
  --auto-rollback=true \
  --promote-step 10 \
  --min-samples 20 \
  --failure-threshold 0.2
```

Blue/green:

```bash
go run ./cmd/aoctl agents rollout \
  --name support-agent \
  --mode bluegreen \
  --active-ref support-agent-v2
```

Disable rollout:

```bash
go run ./cmd/aoctl agents rollout --name support-agent --mode none
```

## `runs`

### List runs

```bash
go run ./cmd/aoctl runs list
```

### Create run

```bash
go run ./cmd/aoctl runs create \
  --name run-1001 \
  --agent-ref support-agent \
  --goal "Send customer update" \
  --inputs-json '{"customerId":"c-123"}' \
  --constraints-json '{"requireApprovalFor":["external_send"]}' \
  --idempotency-key run-1001
```

### Get run

```bash
go run ./cmd/aoctl runs get --name run-1001
```

### Approve or reject a waiting task

```bash
go run ./cmd/aoctl runs approve \
  --name run-1001 \
  --decision approved \
  --actor oncall-user \
  --expected-run-version 3 \
  --expected-task-version 2
```

```bash
go run ./cmd/aoctl runs approve \
  --name run-1001 \
  --decision rejected \
  --actor compliance
```

### Cancel run

```bash
go run ./cmd/aoctl runs cancel --name run-1001 --expected-version 4
```

### Retry task

```bash
go run ./cmd/aoctl runs retry \
  --name run-1001 \
  --task-key task-2 \
  --expected-run-version 5 \
  --expected-task-version 3
```

### List run events

Basic:

```bash
go run ./cmd/aoctl runs events --name run-1001 --limit 50
```

Cursor/since:

```bash
go run ./cmd/aoctl runs events \
  --name run-1001 \
  --limit 50 \
  --cursor 120 \
  --since 2026-02-19T00:00:00Z
```

Opaque page token:

```bash
go run ./cmd/aoctl runs events --name run-1001 --page-token '<TOKEN>'
```

## `queue`

### List DLQ

```bash
go run ./cmd/aoctl queue dlq --limit 100
```

```bash
go run ./cmd/aoctl queue dlq --cursor 1730000000000-0
```

```bash
go run ./cmd/aoctl queue dlq --page-token '<TOKEN>'
```

### Replay DLQ entry

```bash
go run ./cmd/aoctl queue replay --id 1730000000000-0
```

### Discard DLQ entry

```bash
go run ./cmd/aoctl queue discard --id 1730000000000-0
```

## `federation`

### Resolve owner shard for tenant

```bash
go run ./cmd/aoctl federation owner --tenant-id acme
```

### Export tenant snapshot

Print JSON:

```bash
go run ./cmd/aoctl federation snapshot --tenant-id acme
```

Write to file:

```bash
go run ./cmd/aoctl federation snapshot --tenant-id acme --out acme-snapshot.json
```

### Import tenant snapshot

```bash
go run ./cmd/aoctl federation replicate --tenant-id acme --file acme-snapshot.json
```

### Activate temporary failover ownership override

```bash
go run ./cmd/aoctl federation failover --tenant-id acme --duration-sec 600
```

## Common Workflows

## Quick run lifecycle

```bash
go run ./cmd/aoctl runs create --name run-2001 --agent-ref support-agent --goal "Draft and send summary"
go run ./cmd/aoctl runs get --name run-2001
go run ./cmd/aoctl runs events --name run-2001 --limit 20
go run ./cmd/aoctl runs approve --name run-2001 --decision approved --actor oncall
go run ./cmd/aoctl runs get --name run-2001
```

## DLQ triage

```bash
go run ./cmd/aoctl queue dlq --limit 20
go run ./cmd/aoctl queue replay --id <DLQ_ID>
go run ./cmd/aoctl queue discard --id <DLQ_ID>
```

## Troubleshooting

1. `HTTP 401`:
   - Set `--api-key` or `--jwt` correctly.
2. `HTTP 403`:
   - Missing scope or denied by admission webhook.
3. `HTTP 409`:
   - Version conflict, invalid transition, or wrong shard owner.
4. `HTTP 502`:
   - Upstream dependency issue (admission webhook or queue backend).
