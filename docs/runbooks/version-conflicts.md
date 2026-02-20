# Version Conflict Runbook

1. Check concurrent approval/retry traffic.
2. Verify clients send expectedVersion fields.
3. Increase retry backoff and monitor 409 rate.
