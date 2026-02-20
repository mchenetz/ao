# Queue Lag Runbook

1. Check Redis stream pending counts.
2. Scale executor workers.
3. Inspect DLQ and replay safe jobs.
4. Roll back if lag persists after scale.

## Pagination Semantics

1. Prefer `pageToken` for paging `GET /queue/dlq` and `GET /agent-runs/{name}/events`.
2. Tokens are opaque, signed, and expire after 15 minutes.
3. Do not mutate tokens; tampered or expired tokens return `400`.
4. Legacy `cursor` and `since` query params remain supported for debugging.
5. Read `X-Next-Page-Token` from responses when present to continue paging.

## Replay/Discard Safety

1. Replay only when the underlying failure is fixed and reprocessing is idempotent.
2. Before replay, confirm the message payload run/task is still valid and not superseded.
3. Discard only after documenting reason in incident notes or ticket.
4. If replay loops back into DLQ repeatedly, pause replay and investigate root cause.
