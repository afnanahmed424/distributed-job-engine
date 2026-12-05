# ADR-002: Idempotency keys and fencing tokens

Each task gets an idempotency key from the workflow id, step name and input payload. A processed key is stored before the task is marked complete.

The attempt count works as a fencing token. If a dead worker wakes up late, its old attempt number does not match the current attempt, so its result is rejected.
