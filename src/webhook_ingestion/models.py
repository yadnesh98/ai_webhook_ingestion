from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import (
    CHAR,
    DateTime,
    Enum,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from webhook_ingestion.schemas import EventType, ReceiptStatus


class Base(DeclarativeBase):
    pass


event_type_enum = Enum(EventType, name="event_type", native_enum=True)
receipt_status_enum = Enum(ReceiptStatus, name="receipt_status", native_enum=True)


class WebhookReceipt(Base):
    __tablename__ = "webhook_receipts"
    __table_args__ = (
        UniqueConstraint("vendor_slug", "payload_hash", name="uq_receipt_vendor_payload_hash"),
        Index("ix_receipt_work_queue", "status", "next_attempt_at", "received_at"),
    )

    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    vendor_slug: Mapped[str] = mapped_column(String(100), nullable=False)
    payload: Mapped[dict[str, object] | list[object] | object] = mapped_column(
        JSONB, nullable=False
    )
    payload_hash: Mapped[str] = mapped_column(CHAR(64), nullable=False)
    status: Mapped[ReceiptStatus] = mapped_column(
        receipt_status_enum, nullable=False, default=ReceiptStatus.QUEUED
    )
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    processing_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    processing_token: Mapped[UUID | None] = mapped_column(PGUUID(as_uuid=True))
    last_error: Mapped[str | None] = mapped_column(Text)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    normalized_event: Mapped["NormalizedEventRecord | None"] = relationship(
        back_populates="receipt", uselist=False
    )


class NormalizedEventRecord(Base):
    __tablename__ = "normalized_events"
    __table_args__ = (
        Index("ix_normalized_entity_events", "event_type", "entity_key", "occurred_at"),
    )

    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    receipt_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("webhook_receipts.id"), nullable=False, unique=True
    )
    event_type: Mapped[EventType] = mapped_column(event_type_enum, nullable=False)
    entity_key: Mapped[str | None] = mapped_column(String(300))
    canonical_state: Mapped[str | None] = mapped_column(String(40))
    occurred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    external_event_id: Mapped[str | None] = mapped_column(String(300))
    normalized_payload: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    receipt: Mapped[WebhookReceipt] = relationship(back_populates="normalized_event")


class EntitySnapshot(Base):
    __tablename__ = "entity_snapshots"

    event_type: Mapped[EventType] = mapped_column(event_type_enum, primary_key=True)
    entity_key: Mapped[str] = mapped_column(String(300), primary_key=True)
    current_state: Mapped[str] = mapped_column(String(40), nullable=False)
    current_event_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("normalized_events.id"), nullable=False
    )
    current_occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
