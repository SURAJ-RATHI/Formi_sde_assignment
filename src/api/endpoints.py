import logging
from datetime import datetime
from typing import Any, Dict, Optional
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from src.services.post_call_processor import PostCallContext
from src.services.postcall_pipeline import default_pipeline

logger = logging.getLogger(__name__)
router = APIRouter()


class InteractionEndRequest(BaseModel):
    call_sid: Optional[str] = None
    duration_seconds: Optional[int] = None
    call_status: Optional[str] = None
    additional_data: Optional[Dict[str, Any]] = None


class InteractionEndResponse(BaseModel):
    status: str
    interaction_id: str
    message: str
    workflow_id: str


@router.post(
    "/session/{session_id}/interaction/{interaction_id}/end",
    response_model=InteractionEndResponse,
)
async def end_interaction(
    session_id: UUID,
    interaction_id: UUID,
    request: InteractionEndRequest,
):
    try:
        interaction = await _load_interaction(interaction_id)
        if not interaction:
            raise HTTPException(status_code=404, detail="Interaction not found")

        await _update_interaction_status(
            interaction_id=str(interaction_id),
            status="ENDED",
            ended_at=datetime.utcnow(),
            duration=request.duration_seconds,
            call_sid=request.call_sid,
        )

        transcript = interaction.get("conversation_data", {}).get("transcript", [])
        transcript_text = "\n".join(
            f"{turn.get('role', 'unknown')}: {turn.get('content', '')}"
            for turn in transcript
        )
        ctx = PostCallContext(
            interaction_id=str(interaction_id),
            session_id=str(session_id),
            lead_id=interaction["lead_id"],
            campaign_id=interaction["campaign_id"],
            customer_id=interaction["customer_id"],
            agent_id=interaction["agent_id"],
            call_sid=request.call_sid or interaction.get("call_sid", ""),
            transcript_text=transcript_text,
            conversation_data=interaction.get("conversation_data", {}),
            additional_data=request.additional_data or {},
            ended_at=datetime.utcnow(),
            exotel_account_id=interaction.get("exotel_account_id"),
        )

        enqueue_result = default_pipeline.enqueue_interaction(ctx)
        logger.info(
            "interaction_pipeline_enqueued",
            extra={
                "interaction_id": str(interaction_id),
                "workflow_id": enqueue_result["workflow_id"],
                "lane": enqueue_result["lane"],
            },
        )
        return InteractionEndResponse(
            status="ok",
            interaction_id=str(interaction_id),
            message="Interaction ended and processing was durably queued",
            workflow_id=enqueue_result["workflow_id"],
        )
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception(
            "end_interaction_failed",
            extra={"interaction_id": str(interaction_id), "error": str(exc)},
        )
        raise HTTPException(status_code=500, detail="Internal server error")


async def _load_interaction(interaction_id: UUID) -> Optional[Dict[str, Any]]:
    return {
        "id": str(interaction_id),
        "lead_id": "mock-lead-id",
        "campaign_id": "mock-campaign-id",
        "customer_id": "mock-customer-id",
        "agent_id": "mock-agent-id",
        "call_sid": "mock-call-sid",
        "exotel_account_id": "mock-exotel-account",
        "conversation_data": {
            "transcript": [
                {"role": "agent", "content": "Hello, am I speaking with Mr. Sharma?"},
                {"role": "customer", "content": "Yes, speaking."},
                {"role": "agent", "content": "Would you like to reschedule?"},
                {"role": "customer", "content": "Yes, tomorrow at 3:30 PM is confirmed."},
            ]
        },
    }


async def _update_interaction_status(
    interaction_id: str,
    status: str,
    ended_at: datetime,
    duration: Optional[int],
    call_sid: Optional[str],
) -> None:
    logger.info(
        "interaction_status_updated",
        extra={
            "interaction_id": interaction_id,
            "status": status,
            "ended_at": ended_at.isoformat(),
            "duration": duration,
            "call_sid": call_sid,
        },
    )
