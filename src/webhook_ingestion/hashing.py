import hashlib
import json

from webhook_ingestion.schemas import JsonValue


def canonical_payload_bytes(payload: JsonValue) -> bytes:
    """Canonicalize JSON for exact retry dedupe while ignoring object key order."""
    return json.dumps(
        payload, ensure_ascii=False, allow_nan=False, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")


def payload_sha256(payload: JsonValue) -> str:
    """Hash canonical JSON; semantically equivalent but changed events remain distinct."""
    return hashlib.sha256(canonical_payload_bytes(payload)).hexdigest()
