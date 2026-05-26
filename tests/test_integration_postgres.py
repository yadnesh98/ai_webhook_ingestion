import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from webhook_ingestion.api import create_app
from webhook_ingestion.config import Settings
from webhook_ingestion.models import Base
from webhook_ingestion.normalizer import PROMPT_VERSION
from webhook_ingestion.processor import claim_next_receipt, process_one, store_success
from webhook_ingestion.schemas import (
    InvoiceNormalizedEvent,
    ShipmentNormalizedEvent,
    UnclassifiedNormalizedEvent,
)

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(
    not TEST_DATABASE_URL, reason="TEST_DATABASE_URL is required for PostgreSQL integration tests"
)
SAMPLES = Path(__file__).parent.parent / "samples"


def sample(filename: str) -> Any:
    return json.loads((SAMPLES / filename).read_text(encoding="utf-8"))


class FakeNormalizer:
    async def normalize(self, vendor_slug: str, payload: Any) -> Any:
        if "event_msg_id" in payload:
            state = "IN_TRANSIT" if "sailed" in payload["milestone"] else "PICKED_UP"
            return ShipmentNormalizedEvent(
                event_type="SHIPMENT",
                entity_key=payload["container"],
                state=state,
                occurred_at=payload["milestone_at"],
                external_event_id=payload["event_msg_id"],
            )
        if "doc_ref" in payload:
            transaction = payload["transaction"]
            paid = transaction["kind"] == "settled in full"
            return InvoiceNormalizedEvent(
                event_type="INVOICE",
                entity_key=payload["doc_ref"],
                state="PAID" if paid else "ISSUED",
                occurred_at=transaction["settled_at"] if paid else transaction["issued_at"],
            )
        if payload.get("carrier_scac") == "ONEY":
            return ShipmentNormalizedEvent(
                event_type="SHIPMENT",
                entity_key=payload["container_no"],
                state="DELIVERED",
                external_event_id=payload["event_id"],
                occurred_at=datetime.fromisoformat("2026-04-28T09:42:00+07:00"),
            )
        return UnclassifiedNormalizedEvent(
            event_type="UNCLASSIFIED",
            reason="A port advisory is not an entity lifecycle event.",
            occurred_at=payload["issued_at"],
        )


@pytest_asyncio.fixture
async def database() -> async_sessionmaker[AsyncSession]:
    assert TEST_DATABASE_URL is not None
    engine = create_async_engine(TEST_DATABASE_URL)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    yield factory
    await engine.dispose()


@pytest_asyncio.fixture
async def client(database: async_sessionmaker[AsyncSession]) -> httpx.AsyncClient:
    assert TEST_DATABASE_URL is not None
    app = create_app(Settings(database_url=TEST_DATABASE_URL))
    async with app.router.lifespan_context(app):
        app.state.session_factory = database
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as api_client:
            yield api_client


async def drain_worker(database: async_sessionmaker[AsyncSession]) -> None:
    settings = Settings(database_url=TEST_DATABASE_URL or "")
    while await process_one(database, FakeNormalizer(), settings):
        pass


@pytest.mark.asyncio
async def test_duplicate_payload_returns_original_receipt(client: httpx.AsyncClient) -> None:
    payload = sample("maersk_in_transit.json")
    first = await client.post("/v1/vendors/maersk/webhooks", json=payload)
    duplicate = await client.post("/v1/vendors/maersk/webhooks", json=payload)
    other_vendor = await client.post("/v1/vendors/other/webhooks", json=payload)

    assert first.status_code == 202
    assert duplicate.json()["duplicate"] is True
    assert duplicate.json()["receipt_id"] == first.json()["receipt_id"]
    assert other_vendor.json()["receipt_id"] != first.json()["receipt_id"]


@pytest.mark.asyncio
async def test_invalid_json_constant_is_rejected(client: httpx.AsyncClient) -> None:
    response = await client.post(
        "/v1/vendors/malformed/webhooks",
        content=b'{"temperature":NaN}',
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == 400


@pytest.mark.asyncio
async def test_arbitrary_json_values_are_accepted(client: httpx.AsyncClient) -> None:
    for index, payload in enumerate([None, ["event", 1], "plain text webhook"]):
        response = await client.post(
            f"/v1/vendors/arbitrary-{index}/webhooks",
            content=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"},
        )

        assert response.status_code == 202
        assert response.json()["status"] == "QUEUED"


@pytest.mark.asyncio
async def test_oversized_body_is_rejected(client: httpx.AsyncClient) -> None:
    response = await client.post(
        "/v1/vendors/oversized/webhooks",
        content=b'{"body":"' + (b"x" * 1_048_576) + b'"}',
        headers={"Content-Type": "application/json"},
    )

    assert response.status_code == 413


@pytest.mark.asyncio
async def test_out_of_order_shipments_keep_newest_state(
    client: httpx.AsyncClient, database: async_sessionmaker[AsyncSession]
) -> None:
    await client.post("/v1/vendors/maersk/webhooks", json=sample("maersk_in_transit.json"))
    await client.post("/v1/vendors/maersk/webhooks", json=sample("maersk_picked_up.json"))
    await drain_worker(database)

    entity = await client.get("/v1/entities/SHIPMENT/MSKU7748112")
    assert entity.status_code == 200
    assert entity.json()["current_state"] == "IN_TRANSIT"
    assert len(entity.json()["events"]) == 2


@pytest.mark.asyncio
async def test_invoice_and_unclassified_processing(
    client: httpx.AsyncClient, database: async_sessionmaker[AsyncSession]
) -> None:
    paid = await client.post("/v1/vendors/gfp/webhooks", json=sample("invoice_paid.json"))
    await client.post("/v1/vendors/gfp/webhooks", json=sample("invoice_issued.json"))
    advisory = await client.post(
        "/v1/vendors/advisory/webhooks", json=sample("advisory_unclassified.json")
    )
    await client.post("/v1/vendors/one/webhooks", json=sample("one_delivered.json"))
    await drain_worker(database)

    invoice = await client.get("/v1/entities/INVOICE/GFP-INV-2026-Q2-08821")
    advisory_receipt = await client.get(f"/v1/webhooks/{advisory.json()['receipt_id']}")
    delivered_entity = await client.get("/v1/entities/SHIPMENT/TLLU2890442")
    paid_receipt = await client.get(f"/v1/webhooks/{paid.json()['receipt_id']}")

    assert invoice.json()["current_state"] == "PAID"
    assert advisory_receipt.json()["normalized_event"]["event_type"] == "UNCLASSIFIED"
    assert delivered_entity.json()["current_state"] == "DELIVERED"
    assert paid_receipt.json()["status"] == "PROCESSED"
    assert paid_receipt.json()["normalized_event"]["normalized_payload"]["prompt_version"] == (
        PROMPT_VERSION
    )


@pytest.mark.asyncio
async def test_entity_lookup_supports_references_with_slashes(
    client: httpx.AsyncClient, database: async_sessionmaker[AsyncSession]
) -> None:
    payload = sample("invoice_issued.json")
    payload["doc_ref"] = "INV/2026/001"

    await client.post("/v1/vendors/gfp-slash/webhooks", json=payload)
    await drain_worker(database)

    entity = await client.get("/v1/entities/INVOICE/INV/2026/001")
    assert entity.status_code == 200
    assert entity.json()["entity_key"] == "INV/2026/001"


@pytest.mark.asyncio
async def test_concurrent_claim_only_claims_job_once(
    client: httpx.AsyncClient, database: async_sessionmaker[AsyncSession]
) -> None:
    await client.post("/v1/vendors/maersk/webhooks", json=sample("maersk_picked_up.json"))
    settings = Settings(database_url=TEST_DATABASE_URL or "")

    async def claim() -> object:
        async with database() as session:
            return await claim_next_receipt(session, settings)

    first, second = await asyncio.gather(claim(), claim())
    assert (first is None) != (second is None)


@pytest.mark.asyncio
async def test_expired_lease_is_reclaimed_and_stale_worker_cannot_complete(
    client: httpx.AsyncClient, database: async_sessionmaker[AsyncSession]
) -> None:
    payload = sample("maersk_picked_up.json")
    accepted = await client.post("/v1/vendors/maersk-recovery/webhooks", json=payload)
    settings = Settings(database_url=TEST_DATABASE_URL or "")
    initial_time = datetime(2026, 5, 26, 12, 0, tzinfo=UTC)

    async with database() as session:
        first_claim = await claim_next_receipt(session, settings, now=initial_time)
    assert first_claim is not None

    async with database() as session:
        second_claim = await claim_next_receipt(
            session,
            settings,
            now=initial_time + timedelta(seconds=settings.worker_lease_seconds + 1),
        )
    assert second_claim is not None
    assert second_claim[1] != first_claim[1]
    assert second_claim[0].attempt_count == 2

    normalized = await FakeNormalizer().normalize("maersk-recovery", payload)
    async with database() as session:
        stale_stored = await store_success(session, first_claim[0].id, first_claim[1], normalized)
    async with database() as session:
        active_stored = await store_success(
            session, second_claim[0].id, second_claim[1], normalized
        )

    receipt = await client.get(f"/v1/webhooks/{accepted.json()['receipt_id']}")
    assert stale_stored is False
    assert active_stored is True
    assert receipt.json()["status"] == "PROCESSED"
    assert receipt.json()["attempt_count"] == 2


@pytest.mark.asyncio
async def test_payload_instruction_text_does_not_create_business_entity(
    client: httpx.AsyncClient, database: async_sessionmaker[AsyncSession]
) -> None:
    accepted = await client.post(
        "/v1/vendors/advisory-security/webhooks",
        json=sample("advisory_prompt_injection.json"),
    )
    await drain_worker(database)

    receipt = await client.get(f"/v1/webhooks/{accepted.json()['receipt_id']}")
    assert receipt.json()["normalized_event"]["event_type"] == "UNCLASSIFIED"
