# ADR-001: Lease and heartbeat based recovery

Workers take tasks with a lease and keep sending heartbeats. If a heartbeat expires, the orchestrator marks the worker dead and queues the task again.

This is safer than removing a job from a queue as soon as a worker picks it up, because a crash after pickup would lose the job.
