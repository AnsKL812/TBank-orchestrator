"""Формат сообщения в RabbitMQ: {orderId, stepSeq}."""
import json
import uuid

import pytest

from app.worker import decode, encode


def test_round_trip():
    oid = uuid.uuid4()
    assert decode(encode(oid, 7)) == (oid, 7)


def test_wire_format():
    oid = uuid.uuid4()
    assert json.loads(encode(oid, 0)) == {"orderId": str(oid), "stepSeq": 0}


@pytest.mark.parametrize("body", [
    b"not json",
    b"{}",
    b'{"orderId": "not-a-uuid", "stepSeq": 1}',
    b'{"orderId": "6a1f7c1e-9a52-4a8e-9a0b-2f1d3c4b5a69"}',
    b'{"orderId": "6a1f7c1e-9a52-4a8e-9a0b-2f1d3c4b5a69", "stepSeq": -1}',
    b'{"orderId": "6a1f7c1e-9a52-4a8e-9a0b-2f1d3c4b5a69", "stepSeq": "1"}',
    b'{"orderId": "6a1f7c1e-9a52-4a8e-9a0b-2f1d3c4b5a69", "stepSeq": true}',
])
def test_broken_messages_raise(body):
    with pytest.raises((ValueError, KeyError, TypeError)):
        decode(body)
