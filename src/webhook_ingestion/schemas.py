from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

JsonValue = Any


class EventType(StrEnum):
    SHIPMENT = "SHIPMENT"
    INVOICE = "INVOICE"
    UNCLASSIFIED = "UNCLASSIFIED"


class ShipmentState(StrEnum):
    PICKED_UP = "PICKED_UP"
    IN_TRANSIT = "IN_TRANSIT"
    OUT_FOR_DELIVERY = "OUT_FOR_DELIVERY"
    DELIVERED = "DELIVERED"


class InvoiceState(StrEnum):
    ISSUED = "ISSUED"
    PAID = "PAID"
    VOIDED = "VOIDED"
    REFUNDED = "REFUNDED"


class CanonicalState(StrEnum):
    PICKED_UP = "PICKED_UP"
    IN_TRANSIT = "IN_TRANSIT"
    OUT_FOR_DELIVERY = "OUT_FOR_DELIVERY"
    DELIVERED = "DELIVERED"
    ISSUED = "ISSUED"
    PAID = "PAID"
    VOIDED = "VOIDED"
    REFUNDED = "REFUNDED"


class ReceiptStatus(StrEnum):
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    PROCESSED = "PROCESSED"
    FAILED = "FAILED"


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ShipmentNormalizedEvent(StrictModel):
    event_type: Literal[EventType.SHIPMENT]
    entity_key: str = Field(min_length=1, max_length=300, description="Stable shipment reference.")
    state: ShipmentState
    occurred_at: AwareDatetime | None = None
    external_event_id: str | None = Field(default=None, max_length=300)
    transport_document: str | None = None
    container_number: str | None = None
    metadata: list[str] = Field(default_factory=list)


class InvoiceNormalizedEvent(StrictModel):
    event_type: Literal[EventType.INVOICE]
    entity_key: str = Field(min_length=1, max_length=300, description="Stable invoice reference.")
    state: InvoiceState
    occurred_at: AwareDatetime | None = None
    external_event_id: str | None = Field(default=None, max_length=300)
    currency: str | None = None
    amount: str | None = None
    metadata: list[str] = Field(default_factory=list)


class UnclassifiedNormalizedEvent(StrictModel):
    event_type: Literal[EventType.UNCLASSIFIED]
    reason: str = Field(min_length=1)
    occurred_at: AwareDatetime | None = None
    metadata: list[str] = Field(default_factory=list)


NormalizedEvent = Annotated[
    ShipmentNormalizedEvent | InvoiceNormalizedEvent | UnclassifiedNormalizedEvent,
    Field(discriminator="event_type"),
]


class NormalizedEventEnvelope(StrictModel):
    event_type: EventType
    entity_key: str | None = Field(default=None, max_length=300)
    state: CanonicalState | None = None
    occurred_at: AwareDatetime | None = None
    external_event_id: str | None = Field(default=None, max_length=300)
    transport_document: str | None = None
    container_number: str | None = None
    currency: str | None = None
    amount: str | None = None
    reason: str | None = None
    metadata: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_lifecycle_fields(self) -> "NormalizedEventEnvelope":
        shipment_states = {CanonicalState(state.value) for state in ShipmentState}
        invoice_states = {CanonicalState(state.value) for state in InvoiceState}
        if self.event_type is EventType.SHIPMENT:
            if not self.entity_key or self.state not in shipment_states:
                raise ValueError("shipment output must have an entity key and shipment state")
        elif self.event_type is EventType.INVOICE:
            if not self.entity_key or self.state not in invoice_states:
                raise ValueError("invoice output must have an entity key and invoice state")
        elif not self.reason:
            raise ValueError("unclassified output must have a reason")
        return self

    def to_normalized_event(self) -> NormalizedEvent:
        if self.event_type is EventType.SHIPMENT:
            return ShipmentNormalizedEvent(
                event_type=EventType.SHIPMENT,
                entity_key=self.entity_key or "",
                state=ShipmentState(self.state.value if self.state else ""),
                occurred_at=self.occurred_at,
                external_event_id=self.external_event_id,
                transport_document=self.transport_document,
                container_number=self.container_number,
                metadata=self.metadata,
            )
        if self.event_type is EventType.INVOICE:
            return InvoiceNormalizedEvent(
                event_type=EventType.INVOICE,
                entity_key=self.entity_key or "",
                state=InvoiceState(self.state.value if self.state else ""),
                occurred_at=self.occurred_at,
                external_event_id=self.external_event_id,
                currency=self.currency,
                amount=self.amount,
                metadata=self.metadata,
            )
        return UnclassifiedNormalizedEvent(
            event_type=EventType.UNCLASSIFIED,
            reason=self.reason or "",
            occurred_at=self.occurred_at,
            metadata=self.metadata,
        )


class IngestResponse(StrictModel):
    receipt_id: UUID
    status: ReceiptStatus
    duplicate: bool


class NormalizedEventResponse(StrictModel):
    id: UUID
    event_type: EventType
    entity_key: str | None
    canonical_state: str | None
    occurred_at: datetime | None
    external_event_id: str | None
    normalized_payload: dict[str, JsonValue]
    created_at: datetime


class ReceiptResponse(StrictModel):
    receipt_id: UUID
    vendor_slug: str
    status: ReceiptStatus
    attempt_count: int
    received_at: datetime
    processed_at: datetime | None
    last_error: str | None
    normalized_event: NormalizedEventResponse | None


class EntityResponse(StrictModel):
    event_type: EventType
    entity_key: str
    current_state: str
    current_occurred_at: datetime
    updated_at: datetime
    events: list[NormalizedEventResponse]
