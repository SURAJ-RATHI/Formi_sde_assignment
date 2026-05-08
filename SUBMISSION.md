# Post-Call Processing Pipeline - Design Document

**Author:** OpenAI Codex
**Date:** 2026-05-06

---

## 1. Assumptions

1. The call-end webhook must keep its current low-latency contract: accept quickly, persist intent durably, and return before heavy work begins.
2. Transcript text is available when the webhook fires, but the recording may arrive minutes later and should not block analysis.
3. "Immediate" business value means outcomes like confirmed bookings, rebooks, demos, and escalations that can trigger revenue or SLA-sensitive actions.
4. Short transcripts with fewer than 4 turns do not justify LLM spend and can be classified deterministically.
5. Customers can purchase reserved LLM capacity, but unused reserved capacity should return to a shared burst pool.
6. Post-call processing must survive worker restarts, broker issues, and partial failures without silently dropping work.
7. The platform needs traceability per interaction, customer, campaign, and task attempt for billing and on-call debugging.

---

## 2. Problem Diagnosis

The current system spends LLM quota as soon as work arrives, with no admission control, no customer budgeting, and no durable workflow state. At campaign scale that causes three linked failures: rate-limit 429s, queue amplification from retries, and business-visible delays. Recording upload is also coupled to analysis via a fixed 45-second sleep, so even urgent calls wait behind a slow external dependency. Finally, execution state lives in Celery + Redis only, so failures are retried inconsistently and can disappear entirely.

---

## 3. Architecture Overview

```mermaid
flowchart TD
    A[POST /session/.../end] --> B[Persist interaction end + create workflow]
    B --> C[Insert durable tasks]
    C --> D[Recording poll task]
    C --> E[Analysis task]
    E --> F{Lane + budget + rate limit gate}
    F -->|admit| G[LLM analysis]
    F -->|defer| E
    G --> H[Signal jobs task]
    G --> I[Lead stage task]
    D --> J[Audit events]
    G --> J
    H --> J
    I --> J
```

### Key design decisions

1. Replace "fire-and-forget" execution with durable workflow tasks tracked independently from the request lifecycle.
2. Separate recording and analysis into parallel tasks because they are operationally independent.
3. Introduce lane-aware scheduling so hot interactions are processed before deferrable ones.
4. Gate LLM execution before the request is sent, not after.
5. Emit structured audit events at every state transition.

---

## 4. Rate Limit Management

### How you track rate limit usage

I used sliding 60-second windows for:
- Global requests per minute
- Global tokens per minute
- Per-customer tokens per minute

Each completed LLM call records actual token usage back into the scheduler, so budgeting and observability share the same source of truth.

### How you decide what to process now vs. defer

The pipeline classifies each interaction into:
- `skip`: short transcript, no LLM
- `hot`: confirmed booking/rebook/demo/escalation language
- `cold`: deferrable outcomes like not interested or already done

Hot tasks get higher queue priority. Before sending an LLM request, the scheduler checks:
- global RPM
- global TPM
- customer reserved budget + shared burst pool

If any check fails, the task is deferred with a visible audit event and a retry time.

### What happens when the limit is hit

The task is not executed, not failed, and not lost. It is returned to the durable queue with `not_before = now + retry_after`. This turns rate limits into controlled backlog instead of 429 storms.

---

## 5. Per-Customer Token Budgeting

If total capacity is `N` tokens/min and Customer A reserves `R`:

- Customer A is guaranteed up to `R` tokens/min as long as the platform still has global capacity.
- Usage above `R` is treated as overage and can only consume from the shared pool.
- Shared pool = `N - sum(active customer reservations)`.
- If Customer A exceeds its reserved share while shared pool is exhausted, A is deferred without affecting Customer B's reserved capacity.
- If some reserved customers are inactive, their unused headroom naturally becomes part of the shared pool for active customers.

This is not a perfect fairness algorithm, but it is simple, enforceable, and prevents one noisy customer from consuming another customer's purchased allocation.

---

## 6. Differentiated Processing

I chose a lightweight pre-LLM classification policy based on transcript turns and outcome phrases.

Why this mechanism:
- The business urgency is mostly about disposition, not summary quality.
- Lane selection must happen before spending tokens.
- It is easy to explain and override per customer later.

In production I would move this to configurable customer policy rules plus optional lightweight classifier models for ambiguous cases.

---

## 7. Recording Pipeline

The fixed `asyncio.sleep(45)` is replaced by a recording poller that:
- polls Exotel repeatedly
- uses exponential backoff
- distinguishes "not ready yet" from terminal failure
- emits structured success/failure events with interaction ID and attempt count

Recording stays in its own durable task, so analysis can finish even if audio delivery is delayed.

For on-call, a failure now looks like a concrete `recording_poll_failed` event with call SID, attempts, and correlation identifiers.

---

## 8. Reliability & Durability

I replaced the broker-only mental model with durable workflow/task state:
- workflow row per interaction
- task rows per step
- lease/claim model for workers
- retry with backoff
- dead-letter state when max attempts are exhausted

In code, this is represented by `InMemoryDurableTaskStore` for local execution and tests. In production, the same model should live in Postgres using `FOR UPDATE SKIP LOCKED`, leases, and an outbox-style worker loop. The important change is that task state is persisted independently of worker memory or Redis broker state.

---

## 9. Auditability & Observability

### What you log

Every audit event includes:
- `interaction_id`
- `customer_id`
- `workflow_id`
- `task_id` when relevant
- `stage`
- `attempt`
- `details`
- timestamp

This makes it possible to trace one interaction from ingress through recording, analysis, downstream actions, deferments, retries, and final state.

### Alert conditions

- Repeated `task_deferred` due to `rpm_exhausted` or `tpm_exhausted`
- Any `recording_poll_failed`
- Any task entering dead-letter
- Sustained hot-lane queue age above SLA
- Customer budget exhaustion spikes for paid reserved tiers

---

## 10. Data Model

```sql
CREATE TABLE customer_llm_budgets (...);
CREATE TABLE postcall_workflows (...);
CREATE TABLE postcall_tasks (...);
CREATE TABLE audit_events (...);
```

I added these structures to `data/schema.sql` so the queue, budget config, and audit trail have explicit durable homes instead of being implicit in logs or Redis keys.

---

## 11. Security

Sensitive data includes:
- transcripts
- recordings
- lead PII like names, phones, and emails
- downstream CRM payloads

Controls:
- TLS for all external and internal service hops
- encrypted object storage for recordings
- encrypted database volumes / column-level encryption for especially sensitive transcript fields
- role-based access to audit/event data
- avoid logging raw transcript/PII by default; log identifiers and derived metadata instead

---

## 12. API Interface

I kept the `POST /session/.../end` contract intact.

Reason:
- the core problem is downstream orchestration, not request shape
- keeping the ingress contract stable lowers migration risk
- the endpoint now durably enqueues workflow work and returns a workflow ID for traceability

---

## 13. Trade-offs & Alternatives Considered

| Option | Why Considered | Why Rejected / What I Chose Instead |
|--------|---------------|--------------------------------------|
| Keep Celery + add retries | Lowest code churn | Does not solve durable visibility or pre-send rate-limit control |
| Pure Redis scheduler | Fast counters, easy sliding windows | Same durability weakness as current design if used as system of record |
| Full workflow engine (Temporal, etc.) | Strong durability and replay semantics | Good long-term choice, but too heavy for the scope of this implementation |
| LLM for every long call | Highest analysis consistency | Too expensive and unnecessary for clearly low-value outcomes |

---

## 14. Known Weaknesses

1. The local implementation uses in-memory task storage for tests; production should persist the same model in Postgres.
2. Lane classification is heuristic and should become customer-configurable.
3. Shared-pool allocation is safe but not fully fair under heavy multi-customer contention.
4. CRM delivery tracking is still a stub in this codebase.

---

## 15. What I Would Do With More Time

1. Implement the Postgres-backed worker with `SKIP LOCKED`, leases, and dead-letter replay tooling.
2. Add dashboard metrics for queue age, hot-lane SLA, token burn by customer, and deferred-task counts.
3. Make lane policy and customer budgets admin-configurable.
4. Add per-step idempotency keys for CRM/webhook side effects.
5. Encrypt transcript payloads at rest with key rotation and scoped decrypt access.
