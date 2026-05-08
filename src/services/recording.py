import asyncio
import logging
from dataclasses import dataclass
from typing import Awaitable, Callable, Optional

import httpx

from src.config import settings

logger = logging.getLogger(__name__)


class RecordingNotReady(Exception):
    pass


@dataclass(frozen=True)
class RecordingPollResult:
    s3_key: Optional[str]
    attempts: int
    terminal_status: str


class RecordingPoller:
    def __init__(
        self,
        fetch_url: Optional[Callable[[str, str], Awaitable[Optional[str]]]] = None,
        upload: Optional[Callable[[str, str], Awaitable[str]]] = None,
        sleep: Optional[Callable[[float], Awaitable[None]]] = None,
        max_attempts: int = 6,
        base_delay_seconds: int = 5,
        max_delay_seconds: int = 60,
    ) -> None:
        self.fetch_url = fetch_url or _fetch_exotel_recording_url
        self.upload = upload or _upload_to_s3
        self.sleep = sleep or asyncio.sleep
        self.max_attempts = max_attempts
        self.base_delay_seconds = base_delay_seconds
        self.max_delay_seconds = max_delay_seconds

    async def fetch_and_upload_recording(
        self,
        interaction_id: str,
        call_sid: str,
        exotel_account_id: str,
    ) -> RecordingPollResult:
        for attempt in range(1, self.max_attempts + 1):
            try:
                recording_url = await self.fetch_url(call_sid, exotel_account_id)
                if not recording_url:
                    raise RecordingNotReady("recording_not_ready")

                s3_key = await self.upload(recording_url, interaction_id)
                logger.info(
                    "recording_uploaded",
                    extra={
                        "interaction_id": interaction_id,
                        "attempt": attempt,
                        "s3_key": s3_key,
                    },
                )
                return RecordingPollResult(
                    s3_key=s3_key,
                    attempts=attempt,
                    terminal_status="uploaded",
                )
            except RecordingNotReady:
                logger.info(
                    "recording_poll_retry",
                    extra={"interaction_id": interaction_id, "attempt": attempt},
                )
            except Exception as exc:
                logger.warning(
                    "recording_poll_error",
                    extra={
                        "interaction_id": interaction_id,
                        "attempt": attempt,
                        "error": str(exc),
                    },
                )

            if attempt < self.max_attempts:
                await self.sleep(self._backoff_delay(attempt))

        logger.error(
            "recording_poll_failed",
            extra={
                "interaction_id": interaction_id,
                "call_sid": call_sid,
                "attempts": self.max_attempts,
            },
        )
        return RecordingPollResult(
            s3_key=None,
            attempts=self.max_attempts,
            terminal_status="failed",
        )

    def _backoff_delay(self, attempt: int) -> int:
        return min(self.base_delay_seconds * (2 ** (attempt - 1)), self.max_delay_seconds)


async def fetch_and_upload_recording(
    interaction_id: str,
    call_sid: str,
    exotel_account_id: str,
) -> Optional[str]:
    poller = RecordingPoller(
        max_attempts=max(2, settings.POSTCALL_MAX_RETRIES + 3),
        base_delay_seconds=5,
        max_delay_seconds=60,
    )
    result = await poller.fetch_and_upload_recording(
        interaction_id=interaction_id,
        call_sid=call_sid,
        exotel_account_id=exotel_account_id,
    )
    return result.s3_key


async def _fetch_exotel_recording_url(
    call_sid: str, account_id: str
) -> Optional[str]:
    url = f"https://api.exotel.com/v1/Accounts/{account_id}/Calls/{call_sid}/Recording"
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(url)
        if resp.status_code == 200:
            data = resp.json()
            return data.get("recording_url")
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        logger.warning(
            "recording_provider_error",
            extra={"call_sid": call_sid, "status_code": exc.response.status_code},
        )
        return None
    except httpx.HTTPError:
        return None
    return None


async def _upload_to_s3(recording_url: str, interaction_id: str) -> str:
    return f"recordings/{interaction_id}.mp3"
