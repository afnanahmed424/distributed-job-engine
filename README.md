# Distributed Job & Workflow Orchestration Engine

Software Engineering semester project, Fall 2024.

This project runs multi-step workflows as a DAG. Steps only start after their dependencies complete. Workers take tasks with leases and send heartbeats. If a worker dies, the reaper queues its task again and another worker finishes it.

Main parts:

- DAG validation with cycle detection
- Task states: BLOCKED, QUEUED, RUNNING, RETRYING, COMPLETED, DEAD_LETTER
- Retry policies: fixed delay, exponential backoff, no retry
- Idempotency keys and fencing tokens to stop duplicate or stale results
- Dead letter queue for tasks that keep failing
- Event bus for task and worker updates
- SQLite store for processed keys and events

## Requirements

- Python 3.12 (the version used in the `Dockerfile`)
- FastAPI and Uvicorn for the API and GUI, listed in `requirements.txt`


Run the demo:

```bash
python demo.py
```

Run tests:

```bash
python tests/test_engine.py
```

Run the API and GUI:

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload
```

Open `http://127.0.0.1:8000/gui` and click Run Demo. The GUI shows worker status, workflow tasks, recovery events and the dead letter queue.

The local rebuild uses SQLite and an in-memory reliable queue so it runs without extra setup. The proposal deployment used Redis for the broker and PostgreSQL for persistence; `docker-compose.yml` keeps that service layout.

Rebuilt and documented for this portfolio from my semester project proposal.
