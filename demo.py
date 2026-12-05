from app.engine import Orchestrator


def build_demo():
    engine = Orchestrator()
    engine.add_worker("worker-2", now=0)
    engine.add_worker("worker-1", now=0)
    engine.add_worker("worker-3", now=0)
    steps = [
        {"name": "FetchData", "task_type": "fetch"},
        {"name": "TransformData", "task_type": "transform", "depends_on": ["FetchData"], "args": {"kill_worker": True}},
        {"name": "GenerateReport", "task_type": "report", "depends_on": ["TransformData"]},
        {"name": "SendAlert", "task_type": "alert", "depends_on": ["GenerateReport"]},
    ]
    workflow_id = engine.submit_workflow("report pipeline", steps, now=0)
    engine.run_until_done(now=0)
    return engine, workflow_id


if __name__ == "__main__":
    engine, workflow_id = build_demo()
    for event in engine.bus.events:
        print(event["event"], event["data"])
    print("workflow", workflow_id, engine.workflows[workflow_id].status)
    for task in engine.workflow_tasks(workflow_id):
        print(task.step_name, task.status, task.result)
