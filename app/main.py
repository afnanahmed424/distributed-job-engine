from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field, field_validator

from app.engine import Orchestrator
from app.handlers import HANDLERS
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
    depends_on: list[str] = Field(default_factory=list)
    max_retries: int = Field(default=2, ge=0, le=100)
    retry_policy: str = "exponential"
    args: dict = Field(default_factory=dict)

    @field_validator("name", "task_type", "retry_policy")
    @classmethod
    def clean_text(cls, value):
        value = value.strip()
        if not value:
            raise ValueError("value cannot be empty")
        return value

    @field_validator("task_type")
    @classmethod
    def known_task_type(cls, value):
        if value not in HANDLERS:
            raise ValueError("unknown task type")
        return value

    @field_validator("retry_policy")
    @classmethod
    def known_retry_policy(cls, value):
        if value not in {"none", "fixed", "exponential"}:
            raise ValueError("unknown retry policy")
        return value

    @field_validator("depends_on")
    @classmethod
    def clean_dependencies(cls, value):
        cleaned = []
        for item in value:
            item = item.strip()
            if not item:
                raise ValueError("dependency cannot be empty")
            cleaned.append(item)
        return cleaned


class WorkflowIn(BaseModel):
    name: str
    steps: list[StepIn] = Field(min_length=1)

    @field_validator("name")
    @classmethod
    def clean_name(cls, value):
        value = value.strip()
        if not value:
            raise ValueError("workflow name cannot be empty")
        return value


def workflow_events(source_engine, workflow_id):
    task_ids = {task.task_id for task in source_engine.workflow_tasks(workflow_id)}
    events = []
    for event in source_engine.bus.events:
        data = event["data"]
        if data.get("workflow_id") == workflow_id or data.get("task_id") in task_ids:
            events.append(event)
    return events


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
        "events": workflow_events(engine, workflow_id),
        "dlq": [task_id for task_id in engine.dead_letter_queue if engine.tasks[task_id].workflow_id == workflow_id],
    }


@app.get("/")
def home():
    return {"message": "Distributed Job Engine is running"}


@app.get("/gui")
def gui():
    return FileResponse(GUI_FILE)


@app.post("/workflows")
def create_workflow(data: WorkflowIn):
    steps = [step.model_dump() for step in data.steps]
    try:
        workflow_id = engine.submit_workflow(data.name, steps)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error))
    return workflow_data(workflow_id)


@app.post("/workflows/{workflow_id}/run")
def run_workflow(workflow_id: str):
    if workflow_id not in engine.workflows:
        raise HTTPException(status_code=404, detail="workflow not found")
    engine.run_until_done(workflow_id=workflow_id)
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
        "events": workflow_events(demo_engine, workflow_id),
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
