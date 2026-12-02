"""HTTP-клиент к поставщикам: какие ответы считаются отказом, а какие — «результат неизвестен»."""
import json
import uuid

import httpx
import pytest

from app.suppliers import SupplierClient


def make_client(handler) -> SupplierClient:
    client = SupplierClient()
    client.http = httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="http://suppliers")
    return client


def reply(status_code, payload=None, text=None):
    def handler(request):
        if text is not None:
            return httpx.Response(status_code, text=text)
        return httpx.Response(status_code, json=payload)
    return handler


@pytest.mark.parametrize("status_code, payload, kind, ref, reason", [
    (200, {"status": "CONFIRMED", "bookingRef": "HT-1"}, "confirmed", "HT-1", None),
    (422, {"status": "REJECTED", "reason": "NO_AVAILABILITY"}, "rejected", None, "NO_AVAILABILITY"),
    (202, {"status": "PENDING", "bookingRef": "HT-2"}, "pending", "HT-2", None),
    (404, {"status": "NOT_FOUND"}, "not_found", None, None),
    (200, {"status": "CANCELLED"}, "cancelled", None, None),
])
async def test_known_answers(status_code, payload, kind, ref, reason):
    client = make_client(reply(status_code, payload))
    res = await client.status("hotel", "rid-1")
    assert (res.kind, res.booking_ref, res.reason) == (kind, ref, reason)
    await client.close()


@pytest.mark.parametrize("handler, reason", [
    (reply(500, {"error": "internal"}), "HTTP 500"),
    (reply(503, {"error": "down"}), "HTTP 503"),
    (reply(200, text="<html>oops</html>"), "invalid JSON"),
    (reply(200, {"status": "WHATEVER"}), "unexpected answer"),
])
async def test_unclear_answers_are_transient(handler, reason):
    client = make_client(handler)
    res = await client.reserve("flight", "rid-1", uuid.uuid4(), {})
    assert res.kind == "transient"
    assert reason in res.reason
    await client.close()


async def test_timeout_is_transient_not_rejection():
    def handler(request):
        raise httpx.ReadTimeout("slow", request=request)
    client = make_client(handler)
    res = await client.reserve("insurance", "rid-1", uuid.uuid4(), {})
    assert (res.kind, res.reason) == ("transient", "timeout")
    await client.close()


async def test_connection_error_is_transient():
    def handler(request):
        raise httpx.ConnectError("refused", request=request)
    client = make_client(handler)
    res = await client.cancel("hotel", "rid-1")
    assert res.kind == "transient"
    assert "ConnectError" in res.reason
    await client.close()


async def test_requests_hit_expected_urls_and_body():
    seen = []

    def handler(request):
        seen.append((request.method, request.url.path, request.content))
        return httpx.Response(200, json={"status": "CONFIRMED", "bookingRef": "X-1"})

    client = make_client(handler)
    oid = uuid.uuid4()
    await client.reserve("hotel", f"{oid}:hotel", oid, {"hotelId": "H-101"})
    await client.status("hotel", f"{oid}:hotel")
    await client.cancel("hotel", f"{oid}:hotel")
    await client.close()

    assert [(m, p) for m, p, _ in seen] == [
        ("POST", "/suppliers/hotel/reservations"),
        ("GET", f"/suppliers/hotel/reservations/{oid}:hotel"),
        ("POST", f"/suppliers/hotel/reservations/{oid}:hotel/cancel"),
    ]
    assert json.loads(seen[0][2]) == {"requestId": f"{oid}:hotel", "tripId": str(oid), "details": {"hotelId": "H-101"}}
