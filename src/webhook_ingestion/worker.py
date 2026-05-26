import asyncio

from webhook_ingestion.config import get_settings
from webhook_ingestion.database import build_engine, build_session_factory
from webhook_ingestion.logging import configure_logging, get_logger
from webhook_ingestion.normalizer import OpenAIWebhookNormalizer
from webhook_ingestion.processor import run_worker


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    if not settings.openai_api_key:
        raise RuntimeError("OPENAI_API_KEY must be configured for the worker")
    engine = build_engine(settings)
    try:
        normalizer = OpenAIWebhookNormalizer(
            settings.openai_api_key, settings.openai_model, settings.openai_timeout_seconds
        )
        get_logger().info(
            "worker_started",
            model=settings.openai_model,
            openai_timeout_seconds=settings.openai_timeout_seconds,
        )
        await run_worker(build_session_factory(engine), normalizer, settings)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
