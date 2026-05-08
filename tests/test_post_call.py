from unittest.mock import AsyncMock

import pytest

from src.services.post_call_processor import PostCallProcessor
from src.services.rate_limit_scheduler import RateLimitScheduler
from src.services.recording import RecordingPollResult, RecordingPoller


class CountingProcessor(PostCallProcessor):
    def __init__(self, tokens_used: int = 600):
        super().__init__()
        self.tokens_used = tokens_used
        self.calls = 0

    async def _call_llm(self, prompt: str) -> dict:
        self.calls += 1
        response = await super()._call_llm(prompt)
        response["usage"]["total_tokens"] = self.tokens_used
        return response


@pytest.mark.asyncio
async def test_short_transcript_skips_llm(make_post_call_context, make_pipeline):
    processor = CountingProcessor()
    pipeline = make_pipeline(processor=processor)
    ctx = make_post_call_context("short_call_hangup")

    pipeline.enqueue_interaction(ctx)
    await pipeline.run_until_idle()

    assert processor.calls == 0
    events = pipeline.audit.as_dicts(ctx.interaction_id)
    assert any(event["event"] == "short_call_completed" for event in events)


@pytest.mark.asyncio
async def test_hot_lane_executes_before_cold_when_capacity_is_tight(
    make_post_call_context,
    make_pipeline,
    fake_clock,
):
    scheduler = RateLimitScheduler(
        requests_per_minute=1,
        tokens_per_minute=2000,
        now_fn=fake_clock.now,
    )
    processor = CountingProcessor(tokens_used=1000)
    pipeline = make_pipeline(scheduler=scheduler, processor=processor)
    cold_ctx = make_post_call_context(
        "not_interested",
        interaction_id="cold-1",
        additional_data={"estimated_tokens": 1000},
    )
    hot_ctx = make_post_call_context(
        "rebook_confirmed",
        interaction_id="hot-1",
        additional_data={"estimated_tokens": 1000},
    )

    pipeline.enqueue_interaction(cold_ctx)
    pipeline.enqueue_interaction(hot_ctx)
    await pipeline.run_worker_once()
    await pipeline.run_worker_once()
    await pipeline.run_worker_once()

    analysis_events = [
        event for event in pipeline.audit.as_dicts() if event["event"] == "analysis_completed"
    ]
    assert [event["interaction_id"] for event in analysis_events] == ["hot-1"]


@pytest.mark.asyncio
async def test_per_customer_budget_protects_reserved_capacity(
    make_post_call_context,
    make_pipeline,
    fake_clock,
):
    scheduler = RateLimitScheduler(
        requests_per_minute=10,
        tokens_per_minute=1000,
        customer_reserved_tokens_per_minute={
            "customer-a": 400,
            "customer-b": 400,
        },
        now_fn=fake_clock.now,
    )
    processor = CountingProcessor(tokens_used=400)
    pipeline = make_pipeline(scheduler=scheduler, processor=processor)

    ctx_a1 = make_post_call_context(
        "rebook_confirmed",
        interaction_id="a-1",
        customer_id="customer-a",
        additional_data={"estimated_tokens": 400},
    )
    ctx_a2 = make_post_call_context(
        "demo_booked",
        interaction_id="a-2",
        customer_id="customer-a",
        additional_data={"estimated_tokens": 400},
    )
    ctx_b1 = make_post_call_context(
        "escalation_needed",
        interaction_id="b-1",
        customer_id="customer-b",
        additional_data={"estimated_tokens": 400},
    )

    pipeline.enqueue_interaction(ctx_a1)
    pipeline.enqueue_interaction(ctx_a2)
    pipeline.enqueue_interaction(ctx_b1)

    for _ in range(8):
        await pipeline.run_worker_once()

    analysis_events = [
        event for event in pipeline.audit.as_dicts() if event["event"] == "analysis_completed"
    ]
    completed_ids = {event["interaction_id"] for event in analysis_events}

    assert len(completed_ids.intersection({"a-1", "a-2"})) == 1
    assert "b-1" in completed_ids
    deferred_a = {"a-1", "a-2"} - completed_ids
    assert len(deferred_a) == 1
    assert any(
        event["event"] == "task_deferred"
        and event["interaction_id"] in deferred_a
        and event["details"]["reason"] in {"customer_budget_exhausted", "tpm_exhausted"}
        for event in pipeline.audit.as_dicts()
    )


@pytest.mark.asyncio
async def test_global_rate_limit_never_exceeded_under_burst(make_post_call_context, make_pipeline, fake_clock):
    scheduler = RateLimitScheduler(
        requests_per_minute=2,
        tokens_per_minute=900,
        now_fn=fake_clock.now,
    )
    processor = CountingProcessor(tokens_used=400)
    pipeline = make_pipeline(scheduler=scheduler, processor=processor)

    for index in range(5):
        pipeline.enqueue_interaction(
            make_post_call_context(
                "rebook_confirmed",
                interaction_id=f"burst-{index}",
                customer_id=f"customer-{index}",
                additional_data={"estimated_tokens": 400},
            )
        )

    for _ in range(20):
        await pipeline.run_worker_once()

    snapshot = scheduler.snapshot()
    assert snapshot["requests_used"] <= 2
    assert snapshot["tokens_used"] <= 900
    assert any(
        event["event"] == "task_deferred" and event["details"]["reason"] in {"rpm_exhausted", "tpm_exhausted"}
        for event in pipeline.audit.as_dicts()
    )


@pytest.mark.asyncio
async def test_recording_poller_retries_with_backoff_and_succeeds():
    attempts = []

    async def fetch_url(call_sid: str, account_id: str):
        attempts.append((call_sid, account_id))
        if len(attempts) < 3:
            return None
        return "https://recordings.example/final.mp3"

    sleeps = []

    async def sleep(seconds: float):
        sleeps.append(seconds)

    poller = RecordingPoller(
        fetch_url=fetch_url,
        upload=AsyncMock(return_value="recordings/test.mp3"),
        sleep=sleep,
        max_attempts=5,
        base_delay_seconds=2,
        max_delay_seconds=10,
    )

    result = await poller.fetch_and_upload_recording("interaction-1", "call-1", "acct-1")

    assert result == RecordingPollResult(
        s3_key="recordings/test.mp3",
        attempts=3,
        terminal_status="uploaded",
    )
    assert sleeps == [2, 4]


@pytest.mark.asyncio
async def test_durable_task_is_reclaimed_after_worker_restart(make_post_call_context, fake_clock):
    from src.services.audit import InMemoryAuditLog
    from src.services.durable_execution import InMemoryDurableTaskStore
    from src.services.postcall_pipeline import PostCallPipeline

    task_store = InMemoryDurableTaskStore(fake_clock.now)
    audit = InMemoryAuditLog()
    processor = CountingProcessor()

    pipeline_one = PostCallPipeline(
        now_fn=fake_clock.now,
        task_store=task_store,
        audit=audit,
        processor=processor,
        recording_poller=RecordingPoller(
            fetch_url=AsyncMock(return_value="https://recordings.example/call.mp3"),
            upload=AsyncMock(return_value="recordings/test.mp3"),
            sleep=AsyncMock(),
        ),
        scheduler=RateLimitScheduler(10, 5000, now_fn=fake_clock.now),
    )
    ctx = make_post_call_context(
        "rebook_confirmed",
        interaction_id="reclaim-1",
        additional_data={"estimated_tokens": 600},
    )
    pipeline_one.enqueue_interaction(ctx)

    task = task_store.claim_next("worker-a", lease_seconds=5)
    assert task is not None
    assert task.status == "leased"

    fake_clock.advance(6)

    pipeline_two = PostCallPipeline(
        now_fn=fake_clock.now,
        task_store=task_store,
        audit=audit,
        processor=processor,
        recording_poller=RecordingPoller(
            fetch_url=AsyncMock(return_value="https://recordings.example/call.mp3"),
            upload=AsyncMock(return_value="recordings/test.mp3"),
            sleep=AsyncMock(),
        ),
        scheduler=RateLimitScheduler(10, 5000, now_fn=fake_clock.now),
    )
    await pipeline_two.run_until_idle()

    tasks = task_store.list_tasks("reclaim-1")
    assert all(task_item.status == "completed" for task_item in tasks)


@pytest.mark.asyncio
async def test_every_interaction_has_a_complete_audit_trail(make_post_call_context, make_pipeline):
    pipeline = make_pipeline(processor=CountingProcessor())
    ctx = make_post_call_context(
        "demo_booked",
        interaction_id="audit-1",
        additional_data={"estimated_tokens": 600},
    )

    pipeline.enqueue_interaction(ctx)
    await pipeline.run_until_idle()

    events = pipeline.audit.as_dicts("audit-1")
    event_names = {event["event"] for event in events}
    assert {
        "interaction_enqueued",
        "task_claimed",
        "analysis_completed",
        "recording_finished",
        "task_completed",
    }.issubset(event_names)
    assert all(event["interaction_id"] == "audit-1" for event in events)
