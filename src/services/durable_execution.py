import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional


@dataclass
class DurableTask:
    task_type: str
    interaction_id: str
    customer_id: str
    payload: Dict[str, Any]
    priority: int
    max_attempts: int = 5
    workflow_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    status: str = "pending"
    attempt: int = 0
    not_before: float = 0.0
    leased_until: Optional[float] = None
    worker_id: Optional[str] = None
    last_error: Optional[str] = None


class InMemoryDurableTaskStore:
    def __init__(self, now_fn: Callable[[], float]) -> None:
        self.now_fn = now_fn
        self._tasks: Dict[str, DurableTask] = {}

    def enqueue(self, task: DurableTask) -> DurableTask:
        self._tasks[task.id] = task
        return task

    def claim_next(self, worker_id: str, lease_seconds: int = 30) -> Optional[DurableTask]:
        now = self.now_fn()
        self._recover_expired_leases(now)
        candidates = [
            task
            for task in self._tasks.values()
            if task.status == "pending" and task.not_before <= now
        ]
        if not candidates:
            return None
        task = sorted(candidates, key=lambda item: (-item.priority, item.not_before, item.id))[0]
        task.status = "leased"
        task.leased_until = now + lease_seconds
        task.worker_id = worker_id
        task.attempt += 1
        return task

    def complete(self, task_id: str) -> None:
        task = self._tasks[task_id]
        task.status = "completed"
        task.leased_until = None
        task.worker_id = None

    def defer(self, task_id: str, delay_seconds: int, reason: str) -> None:
        task = self._tasks[task_id]
        task.status = "pending"
        task.not_before = self.now_fn() + delay_seconds
        task.leased_until = None
        task.worker_id = None
        task.last_error = reason
        task.attempt -= 1

    def fail(self, task_id: str, error: str, retry_delay_seconds: int) -> None:
        task = self._tasks[task_id]
        task.last_error = error
        task.leased_until = None
        task.worker_id = None
        if task.attempt >= task.max_attempts:
            task.status = "dead_letter"
            return
        task.status = "pending"
        task.not_before = self.now_fn() + retry_delay_seconds

    def list_tasks(self, interaction_id: Optional[str] = None) -> List[DurableTask]:
        tasks = list(self._tasks.values())
        if interaction_id is None:
            return tasks
        return [task for task in tasks if task.interaction_id == interaction_id]

    def active_customer_ids(self, task_type: str) -> List[str]:
        return list(
            {
                task.customer_id
                for task in self._tasks.values()
                if task.task_type == task_type and task.status in {"pending", "leased"}
            }
        )

    def _recover_expired_leases(self, now: float) -> None:
        for task in self._tasks.values():
            if task.status == "leased" and task.leased_until and task.leased_until <= now:
                task.status = "pending"
                task.leased_until = None
                task.worker_id = None
