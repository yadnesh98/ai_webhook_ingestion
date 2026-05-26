from datetime import UTC, datetime
from uuid import UUID

import pytest
from pydantic import ValidationError

from webhook_ingestion.config import Settings
from webhook_ingestion.processor import retry_delay_seconds
from webhook_ingestion.services import should_replace_snapshot


def test_newer_business_event_replaces_snapshot() -> None:
    old = datetime(2026, 4, 19, tzinfo=UTC)
    new = datetime(2026, 4, 21, tzinfo=UTC)

    assert should_replace_snapshot(old, UUID(int=1), new, UUID(int=0))
    assert not should_replace_snapshot(new, UUID(int=1), old, UUID(int=2))


def test_receipt_id_breaks_identical_timestamp_ties() -> None:
    occurred_at = datetime(2026, 4, 21, tzinfo=UTC)

    assert should_replace_snapshot(occurred_at, UUID(int=1), occurred_at, UUID(int=2))


def test_retry_backoff_is_bounded() -> None:
    assert retry_delay_seconds(1) == 1
    assert retry_delay_seconds(4) == 8
    assert retry_delay_seconds(20) == 30


def test_openai_timeout_must_be_shorter_than_processing_lease() -> None:
    with pytest.raises(ValidationError):
        Settings(openai_timeout_seconds=60, worker_lease_seconds=60)
