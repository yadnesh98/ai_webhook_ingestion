"""Create durable webhook ingestion tables.

Revision ID: 20260526_0001
Revises:
Create Date: 2026-05-26
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "20260526_0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

event_type = postgresql.ENUM(
    "SHIPMENT", "INVOICE", "UNCLASSIFIED", name="event_type", create_type=False
)
receipt_status = postgresql.ENUM(
    "QUEUED", "PROCESSING", "PROCESSED", "FAILED", name="receipt_status", create_type=False
)


def upgrade() -> None:
    postgresql.ENUM("SHIPMENT", "INVOICE", "UNCLASSIFIED", name="event_type").create(
        op.get_bind(), checkfirst=True
    )
    postgresql.ENUM("QUEUED", "PROCESSING", "PROCESSED", "FAILED", name="receipt_status").create(
        op.get_bind(), checkfirst=True
    )
    op.create_table(
        "webhook_receipts",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("vendor_slug", sa.String(length=100), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("payload_hash", sa.CHAR(length=64), nullable=False),
        sa.Column("status", receipt_status, nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("processing_started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("processing_token", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column(
            "received_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("vendor_slug", "payload_hash", name="uq_receipt_vendor_payload_hash"),
    )
    op.create_index(
        "ix_receipt_work_queue",
        "webhook_receipts",
        ["status", "next_attempt_at", "received_at"],
    )
    op.create_table(
        "normalized_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("receipt_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_type", event_type, nullable=False),
        sa.Column("entity_key", sa.String(length=300), nullable=True),
        sa.Column("canonical_state", sa.String(length=40), nullable=True),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("external_event_id", sa.String(length=300), nullable=True),
        sa.Column("normalized_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.ForeignKeyConstraint(["receipt_id"], ["webhook_receipts.id"]),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("receipt_id"),
    )
    op.create_index(
        "ix_normalized_entity_events",
        "normalized_events",
        ["event_type", "entity_key", "occurred_at"],
    )
    op.create_table(
        "entity_snapshots",
        sa.Column("event_type", event_type, nullable=False),
        sa.Column("entity_key", sa.String(length=300), nullable=False),
        sa.Column("current_state", sa.String(length=40), nullable=False),
        sa.Column("current_event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("current_occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.ForeignKeyConstraint(["current_event_id"], ["normalized_events.id"]),
        sa.PrimaryKeyConstraint("event_type", "entity_key"),
    )


def downgrade() -> None:
    op.drop_table("entity_snapshots")
    op.drop_index("ix_normalized_entity_events", table_name="normalized_events")
    op.drop_table("normalized_events")
    op.drop_index("ix_receipt_work_queue", table_name="webhook_receipts")
    op.drop_table("webhook_receipts")
    receipt_status.drop(op.get_bind(), checkfirst=True)
    event_type.drop(op.get_bind(), checkfirst=True)
