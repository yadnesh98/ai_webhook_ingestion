import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Never
from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException, Path, Request, Response, status
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_ingestion.config import Settings, get_settings
from webhook_ingestion.database import build_engine, build_session_factory
from webhook_ingestion.logging import configure_logging, get_logger
from webhook_ingestion.schemas import EntityResponse, EventType, IngestResponse, ReceiptResponse
from webhook_ingestion.services import get_entity, get_receipt, ingest_webhook


async def read_limited_body(request: Request, max_bytes: int) -> bytes:
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > max_bytes:
            raise HTTPException(
                status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                detail="webhook body exceeds configured limit",
            )
        body.extend(chunk)
    return bytes(body)


def reject_non_standard_json_constant(_: str) -> Never:
    raise ValueError("JSON non-finite numeric constants are not supported")


def create_app(settings: Settings | None = None) -> FastAPI:
    configured_settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        configure_logging(configured_settings.log_level)
        engine = build_engine(configured_settings)
        application.state.session_factory = build_session_factory(engine)
        yield
        await engine.dispose()

    application = FastAPI(
        title="AI Webhook Ingestion Service",
        version="0.1.0",
        lifespan=lifespan,
    )
    application.state.settings = configured_settings

    async def db_session(request: Request) -> AsyncIterator[AsyncSession]:
        session_factory: async_sessionmaker[AsyncSession] = request.app.state.session_factory
        async with session_factory() as session:
            yield session

    @application.get("/health/live")
    async def liveness() -> dict[str, str]:
        return {"status": "ok"}

    @application.get("/health/ready")
    async def readiness(session: AsyncSession = Depends(db_session)) -> dict[str, str]:
        try:
            await session.execute(text("SELECT 1"))
        except SQLAlchemyError as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="database unavailable"
            ) from error
        return {"status": "ready"}

    @application.post(
        "/v1/vendors/{vendor_slug}/webhooks",
        response_model=IngestResponse,
        status_code=status.HTTP_202_ACCEPTED,
    )
    async def accept_webhook(
        request: Request,
        vendor_slug: str = Path(min_length=1, max_length=100, pattern=r"^[A-Za-z0-9_-]+$"),
        session: AsyncSession = Depends(db_session),
    ) -> IngestResponse:
        raw_body = await read_limited_body(request, configured_settings.max_webhook_body_bytes)
        try:
            payload = json.loads(raw_body, parse_constant=reject_non_standard_json_constant)
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as error:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST, detail="body must contain valid JSON"
            ) from error
        receipt = await ingest_webhook(session, vendor_slug, payload)
        get_logger().info(
            "webhook_accepted",
            receipt_id=str(receipt.receipt_id),
            vendor_slug=vendor_slug,
            status=receipt.status,
            duplicate=receipt.duplicate,
        )
        return receipt

    @application.get("/v1/webhooks/{receipt_id}", response_model=ReceiptResponse)
    async def retrieve_receipt(
        receipt_id: UUID, session: AsyncSession = Depends(db_session)
    ) -> ReceiptResponse:
        receipt = await get_receipt(session, receipt_id)
        if receipt is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="receipt not found")
        return receipt

    @application.get(
        "/v1/entities/{entity_type}/{entity_key:path}",
        response_model=EntityResponse,
    )
    async def retrieve_entity(
        entity_type: EventType,
        entity_key: str,
        session: AsyncSession = Depends(db_session),
    ) -> EntityResponse:
        if entity_type is EventType.UNCLASSIFIED:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="unclassified events do not create entities",
            )
        entity = await get_entity(session, entity_type, entity_key)
        if entity is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="entity not found")
        return entity

    @application.exception_handler(ValidationError)
    async def handle_validation_error(_: Request, __: ValidationError) -> Response:
        return Response(
            content='{"detail":"normalization schema validation failed"}',
            media_type="application/json",
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )

    return application


app = create_app()
