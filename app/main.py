from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel

from app.engine import Orchestrator
from demo import build_demo

app = FastAPI(title="Distributed Job Engine")
engine = Orchestrator()
engine.add_worker("worker-1")
engine.add_worker("worker-2")
engine.add_worker("worker-3")
GUI_FILE = Path(__file__).parent / "static" / "index.html"


class StepIn(BaseModel):
    name: str
    task_type: str
    depends_on: list = []
    max_retries: int = 2
    retry_policy: str = "exponential"
    args: dict = {}


class WorkflowIn(BaseModel):
    name: str
    steps: list


def workflow_data(workflow_id):
    workflow = engine.workflows[workflow_id]
    return {
        "workflow_id": workflow_id,
        "name": workflow.dag_definition["name"],
        "status": workflow.status,
        "workers": [
            {"worker_id": worker.worker_id, "status": worker.status, "active_task_id": worker.active_task_id}
            for worker in engine.workers.values()
        ],
        "tasks": [
            {
                "step": task.step_name,
                "task_type": task.task_type,
                "status": task.status,
                "attempts": task.attempt_count,
                "result": task.result,
            }
            for task in engine.workflow_tasks(workflow_id)
        ],
        "events": engine.bus.events,
        "dlq": engine.dead_letter_queue,
    }


@app.get("/")
def home():
    return {"message": "Distributed Job Engine is running"}


@app.get("/gui")
def gui():
    return FileResponse(GUI_FILE)


@app.post("/workflows")
def create_workflow(data: WorkflowIn):
    steps = []
    for step in data.steps:
        item = StepIn(**step)
        steps.append(item.model_dump())
    try:
        workflow_id = engine.submit_workflow(data.name, steps)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error))
    return workflow_data(workflow_id)


@app.post("/workflows/{workflow_id}/run")
def run_workflow(workflow_id: str):
    if workflow_id not in engine.workflows:
        raise HTTPException(status_code=404, detail="workflow not found")
    engine.run_until_done()
    return workflow_data(workflow_id)


@app.get("/workflows/{workflow_id}")
def get_workflow(workflow_id: str):
    if workflow_id not in engine.workflows:
        raise HTTPException(status_code=404, detail="workflow not found")
    return workflow_data(workflow_id)


@app.post("/demo/run")
def run_demo():
    demo_engine, workflow_id = build_demo()
    return {
        "workflow_id": workflow_id,
        "status": demo_engine.workflows[workflow_id].status,
        "workers": [
            {"worker_id": worker.worker_id, "status": worker.status, "active_task_id": worker.active_task_id}
            for worker in demo_engine.workers.values()
        ],
        "tasks": [
            {"step": task.step_name, "status": task.status, "result": task.result}
            for task in demo_engine.workflow_tasks(workflow_id)
        ],
        "events": demo_engine.bus.events,
        "dlq": demo_engine.dead_letter_queue,
    }


@app.get("/workers")
def workers():
    return [
        {"worker_id": worker.worker_id, "status": worker.status, "active_task_id": worker.active_task_id}
        for worker in engine.workers.values()
    ]


@app.get("/dlq")
def dlq():
    return {"dead_letter_queue": engine.dead_letter_queue}
