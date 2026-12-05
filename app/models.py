from dataclasses import dataclass, field


@dataclass
class WorkflowRun:
    workflow_id: str
    dag_definition: dict
    status: str = "PENDING"
    created_at: float = 0.0


@dataclass
class TaskExecution:
    task_id: str
    workflow_id: str
    step_name: str
    task_type: str
    args: dict
    idempotency_key: str
    depends_on: list = field(default_factory=list)
    status: str = "BLOCKED"
    attempt_count: int = 0
    execution_count: int = 0
    assigned_worker_id: str = None
    lease_expires_at: float = None
    max_retries: int = 2
    retry_policy: str = "exponential"
    next_retry_at: float = None
    result: object = None


@dataclass
class WorkerNode:
    worker_id: str
    last_heartbeat: float = 0.0
    status: str = "ACTIVE"
    active_task_id: str = None
