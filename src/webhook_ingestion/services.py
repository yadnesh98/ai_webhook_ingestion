from datetime import datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from webhook_ingestion.hashing import payload_sha256
from webhook_ingestion.models import EntitySnapshot, NormalizedEventRecord, WebhookReceipt
from webhook_ingestion.schemas import (
    EntityResponse,
    EventType,
    IngestResponse,
    JsonValue,
    NormalizedEventResponse,
    ReceiptResponse,
    ReceiptStatus,
)


def normalized_event_response(record: NormalizedEventRecord) -> NormalizedEventResponse:
    return NormalizedEventResponse(
        id=record.id,
        event_type=record.event_type,
        entity_key=record.entity_key,
        canonical_state=record.canonical_state,
        occurred_at=record.occurred_at,
        external_event_id=record.external_event_id,
        normalized_payload=record.normalized_payload,
        created_at=record.created_at,
    )


async def ingest_webhook(
    session: AsyncSession, vendor_slug: str, payload: JsonValue
) -> IngestResponse:
    digest = payload_sha256(payload)
    statement = (
        insert(WebhookReceipt)
        .values(
            vendor_slug=vendor_slug,
            payload=payload,
            payload_hash=digest,
            status=ReceiptStatus.QUEUED,
        )
        .on_conflict_do_nothing(index_elements=["vendor_slug", "payload_hash"])
        .returning(WebhookReceipt.id, WebhookReceipt.status)
    )
    inserted = (await session.execute(statement)).one_or_none()
    if inserted is not None:
        await session.commit()
        return IngestResponse(receipt_id=inserted.id, status=inserted.status, duplicate=False)

    existing = (
        await session.execute(
            select(WebhookReceipt).where(
                WebhookReceipt.vendor_slug == vendor_slug,
                WebhookReceipt.payload_hash == digest,
            )
        )
    ).scalar_one()
    await session.commit()
    return IngestResponse(receipt_id=existing.id, status=existing.status, duplicate=True)


async def get_receipt(session: AsyncSession, receipt_id: UUID) -> ReceiptResponse | None:
    receipt = (
        await session.execute(
            select(WebhookReceipt)
            .options(selectinload(WebhookReceipt.normalized_event))
            .where(WebhookReceipt.id == receipt_id)
        )
    ).scalar_one_or_none()
    if receipt is None:
        return None
    event = (
        normalized_event_response(receipt.normalized_event)
        if receipt.normalized_event is not None
        else None
    )
    return ReceiptResponse(
        receipt_id=receipt.id,
        vendor_slug=receipt.vendor_slug,
        status=receipt.status,
        attempt_count=receipt.attempt_count,
        received_at=receipt.received_at,
        processed_at=receipt.processed_at,
        last_error=receipt.last_error,
        normalized_event=event,
    )


async def get_entity(
    session: AsyncSession, event_type: EventType, entity_key: str
) -> EntityResponse | None:
    snapshot = await session.get(EntitySnapshot, (event_type, entity_key))
    if snapshot is None:
        return None
    records = (
        await session.scalars(
            select(NormalizedEventRecord)
            .where(
                NormalizedEventRecord.event_type == event_type,
                NormalizedEventRecord.entity_key == entity_key,
            )
            .order_by(
                NormalizedEventRecord.occurred_at.asc().nulls_last(),
                NormalizedEventRecord.created_at.asc(),
                NormalizedEventRecord.id.asc(),
            )
        )
    ).all()
    return EntityResponse(
        event_type=snapshot.event_type,
        entity_key=snapshot.entity_key,
        current_state=snapshot.current_state,
        current_occurred_at=snapshot.current_occurred_at,
        updated_at=snapshot.updated_at,
        events=[normalized_event_response(record) for record in records],
    )


def should_replace_snapshot(
    current_occurred_at: datetime, current_event_id: UUID, occurred_at: datetime, event_id: UUID
) -> bool:
    return (occurred_at, event_id) > (current_occurred_at, current_event_id)
