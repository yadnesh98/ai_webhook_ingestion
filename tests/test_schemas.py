import pytest
from pydantic import ValidationError

from webhook_ingestion.schemas import (
    EventType,
    InvoiceNormalizedEvent,
    NormalizedEventEnvelope,
    ShipmentState,
)


def test_discriminated_shipment_output_is_validated() -> None:
    event = NormalizedEventEnvelope.model_validate(
        {
            "event_type": "SHIPMENT",
            "entity_key": "MSKU7748112",
            "state": "IN_TRANSIT",
            "occurred_at": "2026-04-21T14:47:00Z",
        }
    ).to_normalized_event()

    assert event.event_type is EventType.SHIPMENT
    assert event.state is ShipmentState.IN_TRANSIT


def test_invalid_canonical_state_is_rejected() -> None:
    with pytest.raises(ValidationError):
        NormalizedEventEnvelope.model_validate(
            {"event_type": "SHIPMENT", "entity_key": "M1", "state": "SAILED"}
        )


def test_invoice_requires_entity_key() -> None:
    with pytest.raises(ValidationError):
        InvoiceNormalizedEvent.model_validate({"event_type": "INVOICE", "state": "ISSUED"})


def test_business_timestamp_requires_timezone_for_ordering() -> None:
    with pytest.raises(ValidationError):
        NormalizedEventEnvelope.model_validate(
            {
                "event_type": "SHIPMENT",
                "entity_key": "MSKU7748112",
                "state": "IN_TRANSIT",
                "occurred_at": "2026-04-21T14:47:00",
            }
        )


def test_entity_key_must_fit_persistence_column() -> None:
    with pytest.raises(ValidationError):
        NormalizedEventEnvelope.model_validate(
            {"event_type": "SHIPMENT", "entity_key": "X" * 301, "state": "IN_TRANSIT"}
        )
