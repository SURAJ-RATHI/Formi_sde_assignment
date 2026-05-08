import json
from datetime import datetime
from pathlib import Path
from typing import Optional

import pytest

from src.services.audit import InMemoryAuditLog
from src.services.durable_execution import InMemoryDurableTaskStore
from src.services.post_call_processor import PostCallContext, PostCallProcessor
from src.services.postcall_pipeline import PostCallPipeline
from src.services.rate_limit_scheduler import RateLimitScheduler
from src.services.recording import RecordingPoller


FIXTURES_DIR = Path(__file__).parent / "fixtures"


class FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self.current = start

    def now(self) -> float:
        return self.current

    def advance(self, seconds: float) -> None:
        self.current += seconds


@pytest.fixture
def fake_clock():
    return FakeClock()


@pytest.fixture
def sample_transcripts():
    with open(FIXTURES_DIR / "sample_transcripts.json", encoding="utf-8") as handle:
        return json.load(handle)["transcripts"]


@pytest.fixture
def make_post_call_context(sample_transcripts):
    def _factory(transcript_key: str = "rebook_confirmed", **overrides):
        transcript_data = sample_transcripts[transcript_key]
        transcript = transcript_data["transcript"]
        transcript_text = "\n".join(
            f"{turn['role']}: {turn['content']}" for turn in transcript
        )
        defaults = {
            "interaction_id": "test-interaction-001",
            "session_id": "test-session-001",
            "lead_id": "test-lead-001",
            "campaign_id": "test-campaign-001",
            "customer_id": "test-customer-001",
            "agent_id": "test-agent-001",
            "call_sid": "test-call-sid-001",
            "transcript_text": transcript_text,
            "conversation_data": {"transcript": transcript},
            "additional_data": {},
            "ended_at": datetime.utcnow(),
            "exotel_account_id": "test-exotel-account",
        }
        defaults.update(overrides)
        return PostCallContext(**defaults)

    return _factory


@pytest.fixture
def make_pipeline(fake_clock):
    def _factory(
        *,
        scheduler: Optional[RateLimitScheduler] = None,
        processor: Optional[PostCallProcessor] = None,
        recording_poller: Optional[RecordingPoller] = None,
    ) -> PostCallPipeline:
        return PostCallPipeline(
            now_fn=fake_clock.now,
            task_store=InMemoryDurableTaskStore(fake_clock.now),
            audit=InMemoryAuditLog(),
            scheduler=scheduler
            or RateLimitScheduler(
                requests_per_minute=500,
                tokens_per_minute=90000,
                now_fn=fake_clock.now,
            ),
            processor=processor or PostCallProcessor(),
            recording_poller=recording_poller
            or RecordingPoller(
                fetch_url=_ready_recording_url,
                upload=_fake_upload,
                sleep=_noop_sleep,
            ),
        )

    return _factory


async def _ready_recording_url(call_sid: str, account_id: str) -> str:
    return f"https://recordings.example/{account_id}/{call_sid}.mp3"


async def _fake_upload(recording_url: str, interaction_id: str) -> str:
    return f"recordings/{interaction_id}.mp3"


async def _noop_sleep(seconds: float) -> None:
    return None
