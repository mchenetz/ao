# Admission Webhook Runbook

## Behavior

1. Mutating requests call `ADMISSION_WEBHOOK_URL`.
2. Webhook response `{ "allowed": true }` permits request.
3. `{ "allowed": false, "reason": "..." }` denies with `403`.
4. Timeout/unreachable webhook returns `502`.

## Failure Modes

1. Timeout spike:
   - Symptom: increased `502` on mutating endpoints.
   - Action: reduce webhook latency or increase `ADMISSION_TIMEOUT_MS` carefully.
2. Webhook down:
   - Symptom: all writes fail fast with `502`.
   - Action: restore webhook service; if needed, disable by unsetting `ADMISSION_WEBHOOK_URL`.
3. Policy misconfiguration:
   - Symptom: sustained `403` denials for expected writes.
   - Action: inspect webhook decision logs and request body payload.

## Safe Recovery

1. Confirm webhook health endpoint and dependency health.
2. Re-run one write request manually.
3. Re-enable traffic after successful test write.

