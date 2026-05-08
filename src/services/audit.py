import logging
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional


logger = logging.getLogger(__name__)


@dataclass
class AuditEvent:
    event: str
    interaction_id: str
    customer_id: str
    stage: str
    timestamp: str
    workflow_id: Optional[str] = None
    task_id: Optional[str] = None
    attempt: Optional[int] = None
    details: Optional[Dict[str, Any]] = None


class InMemoryAuditLog:
    def __init__(self) -> None:
        self._events: List[AuditEvent] = []

    def emit(
        self,
        event: str,
        interaction_id: str,
        customer_id: str,
        stage: str,
        workflow_id: Optional[str] = None,
        task_id: Optional[str] = None,
        attempt: Optional[int] = None,
        details: Optional[Dict[str, Any]] = None,
    ) -> AuditEvent:
        record = AuditEvent(
            event=event,
            interaction_id=interaction_id,
            customer_id=customer_id,
            stage=stage,
            timestamp=datetime.now(timezone.utc).isoformat(),
            workflow_id=workflow_id,
            task_id=task_id,
            attempt=attempt,
            details=details or {},
        )
        self._events.append(record)
        logger.info(
            event,
            extra={
                "interaction_id": interaction_id,
                "customer_id": customer_id,
                "stage": stage,
                "workflow_id": workflow_id,
                "task_id": task_id,
                "attempt": attempt,
                "details": details or {},
            },
        )
        return record

    def list_events(self, interaction_id: Optional[str] = None) -> List[AuditEvent]:
        if interaction_id is None:
            return list(self._events)
        return [event for event in self._events if event.interaction_id == interaction_id]

    def as_dicts(self, interaction_id: Optional[str] = None) -> List[Dict[str, Any]]:
        return [asdict(event) for event in self.list_events(interaction_id)]


audit_log = InMemoryAuditLog()
