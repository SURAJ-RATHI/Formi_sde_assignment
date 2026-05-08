from dataclasses import dataclass
from typing import Iterable, List


HOT_KEYWORDS = (
    "confirmed",
    "booked",
    "reschedule",
    "rescheduled",
    "demo",
    "manager",
    "complaint",
    "escalate",
    "escalation",
    "pickup",
)
LOW_INTENT_KEYWORDS = (
    "not interested",
    "don't call",
    "do not call",
    "already booked",
    "already purchased",
    "already booked it",
    "wrong number",
)


@dataclass(frozen=True)
class ProcessingDecision:
    lane: str
    estimated_tokens: int
    should_skip_llm: bool
    reason: str


def transcript_turns(conversation_data: dict) -> List[dict]:
    transcript = (conversation_data or {}).get("transcript", [])
    return transcript if isinstance(transcript, list) else []


def transcript_text(turns: Iterable[dict]) -> str:
    return "\n".join(
        f"{turn.get('role', 'unknown')}: {turn.get('content', '')}" for turn in turns
    )


def classify_processing_lane(
    conversation_data: dict,
    default_estimated_tokens: int,
) -> ProcessingDecision:
    turns = transcript_turns(conversation_data)
    if len(turns) < 4:
        return ProcessingDecision(
            lane="skip",
            estimated_tokens=0,
            should_skip_llm=True,
            reason="short_transcript",
        )

    lowered = transcript_text(turns).lower()
    if any(keyword in lowered for keyword in HOT_KEYWORDS):
        return ProcessingDecision(
            lane="hot",
            estimated_tokens=default_estimated_tokens,
            should_skip_llm=False,
            reason="time_sensitive_outcome",
        )

    if any(keyword in lowered for keyword in LOW_INTENT_KEYWORDS):
        return ProcessingDecision(
            lane="cold",
            estimated_tokens=max(250, default_estimated_tokens // 2),
            should_skip_llm=False,
            reason="deferrable_outcome",
        )

    return ProcessingDecision(
        lane="cold",
        estimated_tokens=default_estimated_tokens,
        should_skip_llm=False,
        reason="default_review",
    )
