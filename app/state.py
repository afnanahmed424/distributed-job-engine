TASK_TRANSITIONS = {
    "BLOCKED": {"QUEUED"},
    "QUEUED": {"RUNNING"},
    "RUNNING": {"COMPLETED", "RETRYING", "DEAD_LETTER", "QUEUED"},
    "RETRYING": {"QUEUED", "DEAD_LETTER"},
    "COMPLETED": set(),
    "DEAD_LETTER": {"QUEUED"},
}


def move_task(task, new_status):
    allowed = TASK_TRANSITIONS[task.status]
    if new_status not in allowed:
        raise ValueError("bad transition " + task.status + " -> " + new_status)
    task.status = new_status
