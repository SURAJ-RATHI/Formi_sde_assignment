import logging
import time
from dataclasses import asdict
from typing import Callable, Dict, Optional

from src.config import settings
from src.services.audit import InMemoryAuditLog, audit_log
from src.services.durable_execution import DurableTask, InMemoryDurableTaskStore
from src.services.post_call_processor import PostCallContext, PostCallProcessor
from src.services.postcall_policy import classify_processing_lane
from src.services.rate_limit_scheduler import RateLimitScheduler
from src.services.recording import RecordingPollResult, RecordingPoller
from src.services.signal_jobs import trigger_signal_jobs, update_lead_stage

logger = logging.getLogger(__name__)


class PostCallPipeline:
    def __init__(
        self,
        *,
        processor: Optional[PostCallProcessor] = None,
        recording_poller: Optional[RecordingPoller] = None,
        scheduler: Optional[RateLimitScheduler] = None,
        task_store: Optional[InMemoryDurableTaskStore] = None,
        audit: Optional[InMemoryAuditLog] = None,
        now_fn: Optional[Callable[[], float]] = None,
    ) -> None:
        self.now_fn = now_fn or time.time
        self.processor = processor or PostCallProcessor()
        self.recording_poller = recording_poller or RecordingPoller()
        self.scheduler = scheduler or RateLimitScheduler(
            requests_per_minute=settings.LLM_REQUESTS_PER_MINUTE,
            tokens_per_minute=settings.LLM_TOKENS_PER_MINUTE,
            now_fn=self.now_fn,
        )
        self.task_store = task_store or InMemoryDurableTaskStore(self.now_fn)
        self.audit = audit or audit_log

    def enqueue_interaction(self, ctx: PostCallContext) -> Dict[str, str]:
        decision = classify_processing_lane(
            ctx.conversation_data,
            default_estimated_tokens=ctx.additional_data.get(
                "estimated_tokens", settings.LLM_AVG_TOKENS_PER_CALL
            ),
        )
        workflow_id = ctx.interaction_id

        self.audit.emit(
            "interaction_enqueued",
            interaction_id=ctx.interaction_id,
            customer_id=ctx.customer_id,
            stage="ingress",
            workflow_id=workflow_id,
            details={
                "lane": decision.lane,
                "skip_llm": decision.should_skip_llm,
                "reason": decision.reason,
            },
        )

        self.task_store.enqueue(
            DurableTask(
                task_type="recording",
                interaction_id=ctx.interaction_id,
                customer_id=ctx.customer_id,
                payload={"ctx": ctx},
                priority=40,
                workflow_id=workflow_id,
            )
        )

        if decision.should_skip_llm:
            self.task_store.enqueue(
                DurableTask(
                    task_type="short_call_finalize",
                    interaction_id=ctx.interaction_id,
                    customer_id=ctx.customer_id,
                    payload={"ctx": ctx, "call_stage": "short_call"},
                    priority=100,
                    workflow_id=workflow_id,
                )
            )
        else:
            priority = 100 if decision.lane == "hot" else 50
            self.task_store.enqueue(
                DurableTask(
                    task_type="analysis",
                    interaction_id=ctx.interaction_id,
                    customer_id=ctx.customer_id,
                    payload={
                        "ctx": ctx,
                        "lane": decision.lane,
                        "estimated_tokens": decision.estimated_tokens,
                    },
                    priority=priority,
                    workflow_id=workflow_id,
                )
            )

        return {"workflow_id": workflow_id, "lane": decision.lane}

    async def run_worker_once(self, worker_id: str = "worker-1") -> bool:
        task = self.task_store.claim_next(worker_id=worker_id, lease_seconds=30)
        if not task:
            return False

        self.audit.emit(
            "task_claimed",
            interaction_id=task.interaction_id,
            customer_id=task.customer_id,
            stage=task.task_type,
            workflow_id=task.workflow_id,
            task_id=task.id,
            attempt=task.attempt,
        )

        try:
            outcome = await self._execute_task(task)
            if outcome == "completed":
                self.task_store.complete(task.id)
                self.audit.emit(
                    "task_completed",
                    interaction_id=task.interaction_id,
                    customer_id=task.customer_id,
                    stage=task.task_type,
                    workflow_id=task.workflow_id,
                    task_id=task.id,
                    attempt=task.attempt,
                )
            return True
        except Exception as exc:
            self.task_store.fail(task.id, str(exc), retry_delay_seconds=min(60, 5 * task.attempt))
            self.audit.emit(
                "task_failed",
                interaction_id=task.interaction_id,
                customer_id=task.customer_id,
                stage=task.task_type,
                workflow_id=task.workflow_id,
                task_id=task.id,
                attempt=task.attempt,
                details={"error": str(exc)},
            )
            return True

    async def run_until_idle(self, max_iterations: int = 1000) -> int:
        completed = 0
        for _ in range(max_iterations):
            progressed = await self.run_worker_once()
            if not progressed:
                break
            completed += 1
        return completed

    async def _execute_task(self, task: DurableTask) -> str:
        if task.task_type == "recording":
            await self._run_recording_task(task)
            return "completed"
        if task.task_type == "analysis":
            return await self._run_analysis_task(task)
        if task.task_type == "signal_jobs":
            await self._run_signal_jobs_task(task)
            return "completed"
        if task.task_type == "lead_stage":
            await self._run_lead_stage_task(task)
            return "completed"
        if task.task_type == "short_call_finalize":
            await self._run_short_call_task(task)
            return "completed"
        raise ValueError(f"unknown_task_type={task.task_type}")

    async def _run_recording_task(self, task: DurableTask) -> None:
        ctx: PostCallContext = task.payload["ctx"]
        result: RecordingPollResult = await self.recording_poller.fetch_and_upload_recording(
            interaction_id=ctx.interaction_id,
            call_sid=ctx.call_sid,
            exotel_account_id=ctx.exotel_account_id or "",
        )
        self.audit.emit(
            "recording_finished",
            interaction_id=ctx.interaction_id,
            customer_id=ctx.customer_id,
            stage="recording",
            workflow_id=task.workflow_id,
            task_id=task.id,
            attempt=task.attempt,
            details=asdict(result),
        )

    async def _run_analysis_task(self, task: DurableTask) -> str:
        ctx: PostCallContext = task.payload["ctx"]
        estimated_tokens = task.payload["estimated_tokens"]
        decision = self.scheduler.admit(
            customer_id=ctx.customer_id,
            estimated_tokens=estimated_tokens,
            active_customers=self.task_store.active_customer_ids("analysis"),
        )
        if not decision.allowed:
            self.task_store.defer(task.id, decision.retry_after_seconds, decision.reason)
            self.audit.emit(
                "task_deferred",
                interaction_id=ctx.interaction_id,
                customer_id=ctx.customer_id,
                stage="analysis",
                workflow_id=task.workflow_id,
                task_id=task.id,
                attempt=task.attempt,
                details={"reason": decision.reason},
            )
            return "deferred"

        result = await self.processor.process_post_call(ctx, single_prompt=True)
        self.scheduler.record_usage(ctx.customer_id, result.tokens_used)
        self.audit.emit(
            "analysis_completed",
            interaction_id=ctx.interaction_id,
            customer_id=ctx.customer_id,
            stage="analysis",
            workflow_id=task.workflow_id,
            task_id=task.id,
            attempt=task.attempt,
            details={
                "call_stage": result.call_stage,
                "tokens_used": result.tokens_used,
                "lane": task.payload["lane"],
            },
        )
        self.task_store.enqueue(
            DurableTask(
                task_type="signal_jobs",
                interaction_id=ctx.interaction_id,
                customer_id=ctx.customer_id,
                payload={
                    "ctx": ctx,
                    "analysis_result": result.raw_response,
                },
                priority=30,
                workflow_id=task.workflow_id,
            )
        )
        return "completed"
        self.task_store.enqueue(
            DurableTask(
                task_type="lead_stage",
                interaction_id=ctx.interaction_id,
                customer_id=ctx.customer_id,
                payload={
                    "ctx": ctx,
                    "call_stage": result.call_stage,
                },
                priority=30,
                workflow_id=task.workflow_id,
            )
        )

    async def _run_signal_jobs_task(self, task: DurableTask) -> None:
        ctx: PostCallContext = task.payload["ctx"]
        await trigger_signal_jobs(
            interaction_id=ctx.interaction_id,
            session_id=ctx.session_id,
            campaign_id=ctx.campaign_id,
            analysis_result=task.payload["analysis_result"],
        )

    async def _run_lead_stage_task(self, task: DurableTask) -> None:
        ctx: PostCallContext = task.payload["ctx"]
        await update_lead_stage(
            lead_id=ctx.lead_id,
            interaction_id=ctx.interaction_id,
            call_stage=task.payload["call_stage"],
        )

    async def _run_short_call_task(self, task: DurableTask) -> None:
        ctx: PostCallContext = task.payload["ctx"]
        call_stage = task.payload["call_stage"]
        await trigger_signal_jobs(
            interaction_id=ctx.interaction_id,
            session_id=ctx.session_id,
            campaign_id=ctx.campaign_id,
            analysis_result={"call_stage": call_stage},
        )
        await update_lead_stage(
            lead_id=ctx.lead_id,
            interaction_id=ctx.interaction_id,
            call_stage=call_stage,
        )
        self.audit.emit(
            "short_call_completed",
            interaction_id=ctx.interaction_id,
            customer_id=ctx.customer_id,
            stage="short_call_finalize",
            workflow_id=task.workflow_id,
            task_id=task.id,
            attempt=task.attempt,
        )


default_pipeline = PostCallPipeline()
