import math

import pytest

from webhook_ingestion.hashing import payload_sha256


def test_hash_is_independent_of_object_key_order() -> None:
    left = {"carrier": "MAEU", "data": {"event": "departed", "at": 1}}
    right = {"data": {"at": 1, "event": "departed"}, "carrier": "MAEU"}

    assert payload_sha256(left) == payload_sha256(right)


def test_hash_distinguishes_array_order() -> None:
    assert payload_sha256([1, 2]) != payload_sha256([2, 1])


def test_hash_rejects_non_finite_json_numbers() -> None:
    with pytest.raises(ValueError):
        payload_sha256({"measurement": math.nan})
