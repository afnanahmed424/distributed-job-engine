import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[1]))

from app.engine import Orchestrator
from app.retry import ExponentialBackoffWithJitter, get_policy
from app.state import move_task
from app.models import TaskExecution


def make_engine():
    engine = Orchestrator()
    engine.add_worker("worker-2", now=0)
    engine.add_worker("worker-1", now=0)
    engine.add_worker("worker-3", now=0)
    return engine


def test_dag_cycle_rejected():
    engine = make_engine()
    steps = [
        {"name": "A", "task_type": "fetch", "depends_on": ["B"]},
        {"name": "B", "task_type": "transform", "depends_on": ["A"]},
    ]
    try:
        engine.submit_workflow("bad", steps, now=0)
        assert False
    except ValueError:
        pass


def test_empty_workflow_rejected():
    engine = make_engine()
    try:
        engine.submit_workflow("empty", [], now=0)
        assert False
    except ValueError:
        pass


def test_unknown_task_type_rejected():
    engine = make_engine()
    try:
        engine.submit_workflow("bad", [{"name": "A", "task_type": "explode"}], now=0)
        assert False
    except ValueError:
        pass


def test_bad_state_transition_rejected():
    task = TaskExecution("task-1", "wf-1", "Fetch", "fetch", {}, "key")
    try:
        move_task(task, "COMPLETED")
        assert False
    except ValueError:
        pass


def test_backoff_math():
    policy = ExponentialBackoffWithJitter(base=1, jitter=0)
    assert policy.delay(1) == 2
    assert policy.delay(2) == 4
    assert policy.delay(3) == 8


def test_retry_policy_selection():
    assert get_policy("none").delay(1) is None
    assert get_policy("fixed").delay(3) == 2
    assert get_policy("exponential").delay(2) == 4


def test_pipeline_completes_in_order():
    engine = make_engine()
    steps = [
        {"name": "FetchData", "task_type": "fetch"},
        {"name": "TransformData", "task_type": "transform", "depends_on": ["FetchData"]},
        {"name": "GenerateReport", "task_type": "report", "depends_on": ["TransformData"]},
        {"name": "SendAlert", "task_type": "alert", "depends_on": ["GenerateReport"]},
    ]
    workflow_id = engine.submit_workflow("pipeline", steps, now=0)
    engine.run_until_done(now=0)
    assert engine.workflows[workflow_id].status == "COMPLETED"
    results = [task.result for task in engine.workflow_tasks(workflow_id)]
    assert results == ["raw data", "clean data", "report ready", "alert sent"]


def test_worker_death_reassigns_task():
    engine = make_engine()
    steps = [
        {"name": "FetchData", "task_type": "fetch"},
        {"name": "TransformData", "task_type": "transform", "depends_on": ["FetchData"], "args": {"kill_worker": True}},
        {"name": "GenerateReport", "task_type": "report", "depends_on": ["TransformData"]},
    ]
    workflow_id = engine.submit_workflow("chaos", steps, now=0)
    engine.run_until_done(now=0)
    assert engine.workflows[workflow_id].status == "COMPLETED"
    assert any(worker.status == "DEAD" for worker in engine.workers.values())
    assert all(count == 1 for count in engine.side_effects.values())


def test_stale_worker_result_rejected():
    engine = make_engine()
    workflow_id = engine.submit_workflow("one", [{"name": "FetchData", "task_type": "fetch"}], now=0)
    task = engine.assign_next("worker-2", now=0)
    old_attempt = task.attempt_count
    engine.workers["worker-2"].last_heartbeat = -10
    engine.reap_dead_workers(now=0)
    task = engine.assign_next("worker-1", now=0)
    assert engine.complete_task(task.task_id, "worker-2", old_attempt, "stale") is False
    assert engine.complete_task(task.task_id, "worker-1", task.attempt_count, "raw data") is True
    assert engine.workflows[workflow_id].status == "COMPLETED"


def test_retry_and_dlq():
    engine = make_engine()
    steps = [
        {"name": "Flaky", "task_type": "flaky"},
        {"name": "Broken", "task_type": "broken", "max_retries": 1},
    ]
    workflow_id = engine.submit_workflow("retry", steps, now=0)
    engine.run_until_done(now=0)
    tasks = {task.step_name: task for task in engine.workflow_tasks(workflow_id)}
    assert tasks["Flaky"].status == "COMPLETED"
    assert tasks["Broken"].status == "DEAD_LETTER"
    assert engine.dead_letter_queue == [tasks["Broken"].task_id]


def test_run_one_workflow_leaves_other_pending():
    engine = make_engine()
    first = engine.submit_workflow("first", [{"name": "A", "task_type": "fetch"}], now=0)
    second = engine.submit_workflow("second", [{"name": "B", "task_type": "fetch"}], now=0)
    engine.run_until_done(now=0, workflow_id=first)
    assert engine.workflows[first].status == "COMPLETED"
    assert engine.workflows[second].status == "RUNNING"


def test_flaky_killed_worker_still_retries():
    engine = make_engine()
    workflow_id = engine.submit_workflow("flaky kill", [{"name": "Flaky", "task_type": "flaky", "args": {"kill_worker": True}}], now=0)
    engine.run_until_done(now=0)
    assert engine.workflows[workflow_id].status == "COMPLETED"
    assert any(event["event"] == "TaskRetrying" for event in engine.bus.events)


def test_many_workflows_no_duplicate_side_effects():
    engine = make_engine()
    workflow_ids = []
    for i in range(20):
        steps = [
            {"name": "FetchData", "task_type": "fetch"},
            {"name": "TransformData", "task_type": "transform", "depends_on": ["FetchData"], "args": {"kill_worker": i == 0}},
        ]
        workflow_ids.append(engine.submit_workflow("pipeline-" + str(i), steps, now=0))
    engine.run_until_done(now=0)
    assert all(engine.workflows[workflow_id].status == "COMPLETED" for workflow_id in workflow_ids)
    assert all(count == 1 for count in engine.side_effects.values())


if __name__ == "__main__":
    test_dag_cycle_rejected()
    test_empty_workflow_rejected()
    test_unknown_task_type_rejected()
    test_bad_state_transition_rejected()
    test_backoff_math()
    test_retry_policy_selection()
    test_pipeline_completes_in_order()
    test_worker_death_reassigns_task()
    test_stale_worker_result_rejected()
    test_retry_and_dlq()
    test_run_one_workflow_leaves_other_pending()
    test_flaky_killed_worker_still_retries()
    test_many_workflows_no_duplicate_side_effects()
    print("all tests passed")
