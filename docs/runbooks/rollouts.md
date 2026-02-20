# Rollout Runbook

## Supported Modes

1. `none`: all new runs resolve to the base agent.
2. `canary`: weighted split between base agent and `canaryRef`.
3. `bluegreen`: all new runs resolve to `activeRef`.

## Update Rollout

```bash
curl -sX POST localhost:8000/agents/support-agent/rollout \
  -H 'content-type: application/json' \
  -H 'X-API-Key: dev-secret' \
  -H 'X-Tenant-ID: acme' \
  -d '{"mode":"canary","canaryRef":"support-agent-v2","canaryWeight":10}'
```

## Promote Canary

1. Increase `canaryWeight` gradually (for example 10 -> 25 -> 50 -> 100).
2. Monitor:
   - `orchestrator_status_total{code="5xx"}`
   - `orchestrator_runs_stuck_running`
   - `orchestrator_runs_stuck_waiting_approval`
3. At `100`, optionally switch to `bluegreen` with `activeRef` set to the new agent and mode `none` on old config.

## Roll Back

1. Set `mode=none`, or in blue/green set `activeRef` back to the previous stable agent.
2. Retry failed tasks/runs where safe.
3. Keep rejected canary version available for forensics before deleting.

