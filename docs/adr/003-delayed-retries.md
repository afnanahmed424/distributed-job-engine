# ADR-003: Delayed retry scheduling

Failed tasks are not retried immediately. The retry policy gives a delay, and the task waits in a delayed list until that time comes.

In a Redis deployment this maps to a sorted set scored by retry time. The local rebuild keeps the same idea with a delayed list so the project runs without extra setup.
