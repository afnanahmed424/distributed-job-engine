import hashlib
import json
import time

from app.events import EventBus
from app.handlers import HANDLERS
from app.models import TaskExecution, WorkerNode, WorkflowRun
from app.retry import get_policy
from app.state import move_task
from app.store import Store


class Orchestrator:
    def __init__(self, store=None, heartbeat_timeout=5, lease_seconds=10):
        self.store = store or Store()
        self.bus = EventBus()
        self.bus.subscribe(self.store.save_event)
        self.workflows = {}
        self.tasks = {}
        self.workers = {}
        self.ready_queue = []
        self.delayed = []
        self.dead_letter_queue = []
        self.side_effects = {}
        self.heartbeat_timeout = heartbeat_timeout
        self.lease_seconds = lease_seconds
        self.workflow_count = 0
        self.task_count = 0

    def add_worker(self, worker_id, now=None):
        now = time.time() if now is None else now
        self.workers[worker_id] = WorkerNode(worker_id, last_heartbeat=now)
        self.bus.publish("WorkerAdded", {"worker_id": worker_id})

    def heartbeat(self, worker_id, now=None):
        now = time.time() if now is None else now
        worker = self.workers[worker_id]
        worker.last_heartbeat = now
        if worker.status == "DEAD":
            worker.status = "ACTIVE"

    def make_key(self, workflow_id, step_name, args):
        text = workflow_id + step_name + json.dumps(args, sort_keys=True)
        return hashlib.sha256(text.encode()).hexdigest()[:16]

    def check_dag(self, steps):
        if not steps or not isinstance(steps, (list, tuple)):
            raise ValueError("workflow needs at least one step")
        for step in steps:
            if not isinstance(step, dict):
                raise ValueError("step must be a dictionary")
            if not isinstance(step.get("name"), str) or not step["name"].strip():
                raise ValueError("step name cannot be empty")
            if not isinstance(step.get("depends_on", []), list):
                raise ValueError("depends_on must be a list")
            if not isinstance(step.get("args", {}), dict):
                raise ValueError("args must be a dictionary")
            if step.get("task_type") not in HANDLERS:
                raise ValueError("unknown task type")
            max_retries = step.get("max_retries", 2)
            if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0 or max_retries > 100:
                raise ValueError("max_retries must be between 0 and 100")
            if step.get("retry_policy", "exponential") not in {"none", "fixed", "exponential"}:
                raise ValueError("unknown retry policy")
        names = [step["name"] for step in steps]
        if len(names) != len(set(names)):
            raise ValueError("duplicate step name")
        indegree = {name: 0 for name in names}
        children = {name: [] for name in names}
        for step in steps:
            for parent in step.get("depends_on", []):
                if parent not in indegree:
                    raise ValueError("missing dependency " + parent)
                indegree[step["name"]] += 1
                children[parent].append(step["name"])
        queue = [name for name in names if indegree[name] == 0]
        seen = 0
        while queue:
            name = queue.pop(0)
            seen += 1
            for child in children[name]:
                indegree[child] -= 1
                if indegree[child] == 0:
                    queue.append(child)
        if seen != len(names):
            raise ValueError("cycle in workflow")

    def submit_workflow(self, name, steps, now=None):
        now = time.time() if now is None else now
        if not isinstance(name, str) or not name.strip():
            raise ValueError("workflow name cannot be empty")
        self.check_dag(steps)
        self.workflow_count += 1
        workflow_id = "wf-" + str(self.workflow_count)
        workflow = WorkflowRun(workflow_id, {"name": name, "steps": steps}, "RUNNING", now)
        self.workflows[workflow_id] = workflow
        for step in steps:
            self.task_count += 1
            task_id = "task-" + str(self.task_count)
            args = dict(step.get("args", {}))
            task = TaskExecution(
                task_id=task_id,
                workflow_id=workflow_id,
                step_name=step["name"],
                task_type=step["task_type"],
                args=args,
                idempotency_key=self.make_key(workflow_id, step["name"], args),
                depends_on=list(step.get("depends_on", [])),
                max_retries=step.get("max_retries", 2),
                retry_policy=step.get("retry_policy", "exponential"),
            )
            self.tasks[task_id] = task
            if not task.depends_on:
                move_task(task, "QUEUED")
                self.ready_queue.append(task_id)
        self.bus.publish("WorkflowSubmitted", {"workflow_id": workflow_id})
        return workflow_id

    def workflow_tasks(self, workflow_id):
        return [task for task in self.tasks.values() if task.workflow_id == workflow_id]

    def unblock_children(self, workflow_id):
        done = {task.step_name for task in self.workflow_tasks(workflow_id) if task.status == "COMPLETED"}
        for task in self.workflow_tasks(workflow_id):
            if task.status == "BLOCKED" and set(task.depends_on).issubset(done):
                move_task(task, "QUEUED")
                self.ready_queue.append(task.task_id)

    def update_workflow_status(self, workflow_id):
        tasks = self.workflow_tasks(workflow_id)
        workflow = self.workflows[workflow_id]
        if all(task.status == "COMPLETED" for task in tasks):
            workflow.status = "COMPLETED"
        elif any(task.status == "DEAD_LETTER" for task in tasks):
            workflow.status = "FAILED"

    def assign_next(self, worker_id, now=None, workflow_id=None):
        now = time.time() if now is None else now
        worker = self.workers[worker_id]
        if worker.status != "ACTIVE" or worker.active_task_id is not None or not self.ready_queue:
            return None
        task_id = None
        for queued_id in self.ready_queue:
            if workflow_id is None or self.tasks[queued_id].workflow_id == workflow_id:
                task_id = queued_id
                break
        if task_id is None:
            return None
        self.ready_queue.remove(task_id)
        task = self.tasks[task_id]
        move_task(task, "RUNNING")
        task.attempt_count += 1
        task.assigned_worker_id = worker_id
        task.lease_expires_at = now + self.lease_seconds
        worker.active_task_id = task_id
        self.heartbeat(worker_id, now)
        self.bus.publish("TaskStarted", {"task_id": task_id, "worker_id": worker_id, "attempt": task.attempt_count})
        return task

    def complete_task(self, task_id, worker_id, attempt_count, result):
        task = self.tasks[task_id]
        worker = self.workers[worker_id]
        if task.status != "RUNNING" or task.assigned_worker_id != worker_id or task.attempt_count != attempt_count:
            self.bus.publish("StaleResultRejected", {"task_id": task_id, "worker_id": worker_id})
            return False
        if self.store.is_processed(task.idempotency_key):
            self.bus.publish("DuplicateRejected", {"task_id": task_id})
            return False
        if not self.store.mark_processed(task.idempotency_key, result):
            return False
        self.side_effects[task.idempotency_key] = self.side_effects.get(task.idempotency_key, 0) + 1
        task.result = result
        move_task(task, "COMPLETED")
        task.assigned_worker_id = None
        worker.active_task_id = None
        self.bus.publish("TaskCompleted", {"task_id": task_id, "worker_id": worker_id})
        self.unblock_children(task.workflow_id)
        self.update_workflow_status(task.workflow_id)
        return True

    def fail_task(self, task_id, worker_id, attempt_count, error, now=None):
        now = time.time() if now is None else now
        task = self.tasks[task_id]
        worker = self.workers[worker_id]
        if task.status != "RUNNING" or task.assigned_worker_id != worker_id or task.attempt_count != attempt_count:
            return False
        worker.active_task_id = None
        task.assigned_worker_id = None
        policy = get_policy(task.retry_policy)
        delay = policy.delay(task.execution_count)
        if delay is not None and task.execution_count <= task.max_retries:
            move_task(task, "RETRYING")
            task.next_retry_at = now + delay
            self.delayed.append(task_id)
            self.bus.publish("TaskRetrying", {"task_id": task_id, "delay": delay, "error": str(error)})
        else:
            move_task(task, "DEAD_LETTER")
            self.dead_letter_queue.append(task_id)
            self.bus.publish("TaskMovedToDLQ", {"task_id": task_id, "error": str(error)})
        self.update_workflow_status(task.workflow_id)
        return True

    def move_due_retries(self, now=None, workflow_id=None):
        now = time.time() if now is None else now
        due = []
        for task_id in list(self.delayed):
            task = self.tasks[task_id]
            if workflow_id is not None and task.workflow_id != workflow_id:
                continue
            if task.next_retry_at is not None and task.next_retry_at <= now:
                due.append(task_id)
                self.delayed.remove(task_id)
                move_task(task, "QUEUED")
                self.ready_queue.append(task_id)
        return due

    def reap_dead_workers(self, now=None):
        now = time.time() if now is None else now
        reaped = []
        for worker in self.workers.values():
            if worker.status == "ACTIVE" and now - worker.last_heartbeat > self.heartbeat_timeout:
                worker.status = "DEAD"
                self.bus.publish("WorkerDied", {"worker_id": worker.worker_id})
                if worker.active_task_id is not None:
                    task = self.tasks[worker.active_task_id]
                    if task.status == "RUNNING":
                        task.attempt_count += 1
                        task.assigned_worker_id = None
                        move_task(task, "QUEUED")
                        self.ready_queue.insert(0, task.task_id)
                        self.bus.publish("TaskRequeued", {"task_id": task.task_id, "attempt": task.attempt_count})
                    worker.active_task_id = None
                reaped.append(worker.worker_id)
        return reaped

    def execute_next(self, worker_id, now=None, workflow_id=None):
        now = time.time() if now is None else now
        task = self.assign_next(worker_id, now, workflow_id)
        if task is None:
            return False
        args = dict(task.args)
        if args.get("kill_worker") and task.attempt_count == 1:
            self.workers[worker_id].last_heartbeat = now - self.heartbeat_timeout - 1
            return True
        args["attempt"] = task.execution_count
        task.execution_count += 1
        try:
            handler = HANDLERS[task.task_type]
            result = handler(args)
            self.complete_task(task.task_id, worker_id, task.attempt_count, result)
        except Exception as error:
            self.fail_task(task.task_id, worker_id, task.attempt_count, error, now)
        return True

    def run_until_done(self, now=None, limit=500, workflow_id=None):
        now = time.time() if now is None else now
        steps = 0
        while steps < limit:
            self.move_due_retries(now, workflow_id)
            self.reap_dead_workers(now)
            active = [w.worker_id for w in self.workers.values() if w.status == "ACTIVE"]
            did_work = False
            for worker_id in active:
                if self.execute_next(worker_id, now, workflow_id):
                    did_work = True
                    steps += 1
            if did_work:
                continue
            delayed = [task_id for task_id in self.delayed if workflow_id is None or self.tasks[task_id].workflow_id == workflow_id]
            if delayed:
                now = min(self.tasks[task_id].next_retry_at for task_id in delayed)
                for worker in self.workers.values():
                    if worker.status == "ACTIVE" and worker.active_task_id is None:
                        worker.last_heartbeat = now
                continue
            break
        return now

    def replay_dlq(self, task_id):
        task = self.tasks[task_id]
        if task.status != "DEAD_LETTER":
            return False
        self.dead_letter_queue.remove(task_id)
        task.attempt_count = 0
        move_task(task, "QUEUED")
        self.ready_queue.append(task_id)
        return True
