import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from openai import (
    APIConnectionError,
    APITimeoutError,
    InternalServerError,
    OpenAIError,
    RateLimitError,
)
from pydantic import ValidationError
from sqlalchemy import or_, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_ingestion.config import Settings
from webhook_ingestion.logging import get_logger
from webhook_ingestion.models import EntitySnapshot, NormalizedEventRecord, WebhookReceipt
from webhook_ingestion.normalizer import (
    PROMPT_VERSION,
    NormalizationOutputError,
    WebhookNormalizer,
)
from webhook_ingestion.schemas import (
    EventType,
    InvoiceNormalizedEvent,
    NormalizedEvent,
    ReceiptStatus,
    ShipmentNormalizedEvent,
)

TransientNormalizationError = (
    APIConnectionError,
    APITimeoutError,
    InternalServerError,
    TimeoutError,
)
TerminalNormalizationError = (NormalizationOutputError, ValidationError)


def retry_delay_seconds(attempt_count: int) -> int:
    delay = 1 << max(0, attempt_count - 1)
    return delay if delay < 30 else 30


async def recover_expired_leases(session: AsyncSession, now: datetime) -> None:
    await session.execute(
        update(WebhookReceipt)
        .where(
            WebhookReceipt.status == ReceiptStatus.PROCESSING,
            WebhookReceipt.lease_expires_at <= now,
        )
        .values(
            status=ReceiptStatus.QUEUED,
            next_attempt_at=now,
            processing_started_at=None,
            lease_expires_at=None,
            processing_token=None,
            last_error="processing lease expired; queued for retry",
        )
    )
    await session.commit()


async def claim_next_receipt(
    session: AsyncSession, settings: Settings, now: datetime | None = None
) -> tuple[WebhookReceipt, UUID] | None:
    claim_time = now or datetime.now(UTC)
    await recover_expired_leases(session, claim_time)
    receipt = (
        await session.execute(
            select(WebhookReceipt)
            .where(
                WebhookReceipt.status == ReceiptStatus.QUEUED,
                or_(
                    WebhookReceipt.next_attempt_at.is_(None),
                    WebhookReceipt.next_attempt_at <= claim_time,
                ),
            )
            .order_by(WebhookReceipt.received_at.asc())
            .with_for_update(skip_locked=True)
            .limit(1)
        )
    ).scalar_one_or_none()
    if receipt is None:
        await session.rollback()
        return None
    token = uuid4()
    receipt.status = ReceiptStatus.PROCESSING
    receipt.attempt_count += 1
    receipt.processing_started_at = claim_time
    receipt.lease_expires_at = claim_time + timedelta(seconds=settings.worker_lease_seconds)
    receipt.processing_token = token
    receipt.next_attempt_at = None
    await session.commit()
    return receipt, token


async def _locked_owned_receipt(
    session: AsyncSession, receipt_id: UUID, token: UUID
) -> WebhookReceipt | None:
    # A reclaimed job has a new token, so an expired worker cannot commit late.
    return (
        await session.execute(
            select(WebhookReceipt)
            .where(
                WebhookReceipt.id == receipt_id,
                WebhookReceipt.status == ReceiptStatus.PROCESSING,
                WebhookReceipt.processing_token == token,
            )
            .with_for_update()
        )
    ).scalar_one_or_none()


def _event_record(
    receipt: WebhookReceipt, normalized: NormalizedEvent
) -> tuple[NormalizedEventRecord, datetime, str | None]:
    effective_occurred_at = normalized.occurred_at or receipt.received_at
    payload = normalized.model_dump(mode="json")
    payload["occurred_at_source"] = (
        "payload" if normalized.occurred_at is not None else "receipt_time_fallback"
    )
    payload["prompt_version"] = PROMPT_VERSION
    state = (
        normalized.state.value
        if isinstance(normalized, (ShipmentNormalizedEvent, InvoiceNormalizedEvent))
        else None
    )
    entity_key = (
        normalized.entity_key
        if isinstance(normalized, (ShipmentNormalizedEvent, InvoiceNormalizedEvent))
        else None
    )
    external_id = (
        normalized.external_event_id
        if isinstance(normalized, (ShipmentNormalizedEvent, InvoiceNormalizedEvent))
        else None
    )
    return (
        NormalizedEventRecord(
            receipt_id=receipt.id,
            event_type=EventType(normalized.event_type),
            entity_key=entity_key,
            canonical_state=state,
            occurred_at=effective_occurred_at,
            external_event_id=external_id,
            normalized_payload=payload,
        ),
        effective_occurred_at,
        state,
    )


async def store_success(
    session: AsyncSession, receipt_id: UUID, token: UUID, normalized: NormalizedEvent
) -> bool:
    receipt = await _locked_owned_receipt(session, receipt_id, token)
    if receipt is None:
        await session.rollback()
        return False
    record, effective_occurred_at, state = _event_record(receipt, normalized)
    session.add(record)
    await session.flush()

    if record.event_type is not EventType.UNCLASSIFIED and record.entity_key is not None and state:
        # Keep immutable history, but advance current state only for the newest
        # business event; event ID deterministically breaks timestamp ties.
        incoming_order = (effective_occurred_at, record.id)
        await session.execute(
            insert(EntitySnapshot)
            .values(
                event_type=record.event_type,
                entity_key=record.entity_key,
                current_state=state,
                current_event_id=record.id,
                current_occurred_at=effective_occurred_at,
            )
            .on_conflict_do_update(
                index_elements=["event_type", "entity_key"],
                set_={
                    "current_state": state,
                    "current_event_id": record.id,
                    "current_occurred_at": effective_occurred_at,
                    "updated_at": datetime.now(UTC),
                },
                where=tuple_(EntitySnapshot.current_occurred_at, EntitySnapshot.current_event_id)
                < incoming_order,
            )
        )

    receipt.status = ReceiptStatus.PROCESSED
    receipt.processed_at = datetime.now(UTC)
    receipt.processing_started_at = None
    receipt.lease_expires_at = None
    receipt.processing_token = None
    receipt.last_error = None
    await session.commit()
    return True


async def store_failure(
    session: AsyncSession,
    settings: Settings,
    receipt_id: UUID,
    token: UUID,
    safe_message: str,
    retryable: bool,
) -> None:
    receipt = await _locked_owned_receipt(session, receipt_id, token)
    if receipt is None:
        await session.rollback()
        return
    can_retry = retryable and receipt.attempt_count < settings.worker_max_attempts
    receipt.status = ReceiptStatus.QUEUED if can_retry else ReceiptStatus.FAILED
    receipt.next_attempt_at = (
        datetime.now(UTC) + timedelta(seconds=retry_delay_seconds(receipt.attempt_count))
        if can_retry
        else None
    )
    receipt.processing_started_at = None
    receipt.lease_expires_at = None
    receipt.processing_token = None
    receipt.last_error = safe_message
    await session.commit()


async def process_one(
    session_factory: async_sessionmaker[AsyncSession],
    normalizer: WebhookNormalizer,
    settings: Settings,
) -> bool:
    async with session_factory() as claim_session:
        claimed = await claim_next_receipt(claim_session, settings)
    if claimed is None:
        return False
    receipt, token = claimed
    log = get_logger().bind(
        receipt_id=str(receipt.id), vendor_slug=receipt.vendor_slug, attempt=receipt.attempt_count
    )
    try:
        normalized = await normalizer.normalize(receipt.vendor_slug, receipt.payload)
        async with session_factory() as store_session:
            stored = await store_success(store_session, receipt.id, token, normalized)
        if stored:
            log.info("webhook_processed", event_type=normalized.event_type)
        else:
            log.warning("webhook_claim_expired_before_completion")
    except TransientNormalizationError:
        async with session_factory() as failure_session:
            await store_failure(
                failure_session,
                settings,
                receipt.id,
                token,
                "transient normalization failure",
                True,
            )
        log.warning("webhook_normalization_retry_scheduled")
    except RateLimitError as error:
        quota_exhausted = error.code == "insufficient_quota"
        failure_message = (
            "provider quota unavailable" if quota_exhausted else "transient normalization failure"
        )
        async with session_factory() as failure_session:
            await store_failure(
                failure_session,
                settings,
                receipt.id,
                token,
                failure_message,
                not quota_exhausted,
            )
        if quota_exhausted:
            log.error("webhook_provider_quota_unavailable")
        else:
            log.warning("webhook_normalization_retry_scheduled")
    except TerminalNormalizationError:
        async with session_factory() as failure_session:
            await store_failure(
                failure_session, settings, receipt.id, token, "invalid normalization output", False
            )
        log.error("webhook_normalization_failed")
    except OpenAIError:
        async with session_factory() as failure_session:
            await store_failure(
                failure_session,
                settings,
                receipt.id,
                token,
                "non-retryable provider failure",
                False,
            )
        log.error("webhook_provider_request_failed")
    return True


async def run_worker(
    session_factory: async_sessionmaker[AsyncSession],
    normalizer: WebhookNormalizer,
    settings: Settings,
    should_stop: Callable[[], bool] | None = None,
) -> None:
    while should_stop is None or not should_stop():
        handled = await process_one(session_factory, normalizer, settings)
        if not handled:
            await asyncio.sleep(settings.worker_poll_interval_seconds)
