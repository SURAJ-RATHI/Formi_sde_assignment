"""
Compatibility wrapper for environments that still invoke a Celery task entrypoint.

The durable workflow lives in src.services.postcall_pipeline. This module keeps
the old task name available while routing execution through the new scheduler.
"""

import asyncio
from datetime import datetime
from typing import Any, Dict

from src.tasks.celery_app import celery_app
from src.services.post_call_processor import PostCallContext
from src.services.postcall_pipeline import default_pipeline


@celery_app.task(name="process_interaction_end_background_task", bind=True, queue="postcall_processing")
def process_interaction_end_background_task(self, payload: Dict[str, Any]):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        ctx = PostCallContext(
            interaction_id=payload["interaction_id"],
            session_id=payload["session_id"],
            lead_id=payload["lead_id"],
            campaign_id=payload["campaign_id"],
            customer_id=payload["customer_id"],
            agent_id=payload["agent_id"],
            call_sid=payload.get("call_sid", ""),
            transcript_text=payload.get("transcript_text", ""),
            conversation_data=payload.get("conversation_data", {}),
            additional_data=payload.get("additional_data", {}),
            ended_at=datetime.fromisoformat(payload["ended_at"]),
            exotel_account_id=payload.get("exotel_account_id"),
        )
        default_pipeline.enqueue_interaction(ctx)
        loop.run_until_complete(default_pipeline.run_until_idle())
    finally:
        loop.close()
