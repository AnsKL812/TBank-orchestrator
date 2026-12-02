"""Интеграционные тесты: настоящий API + PostgreSQL + имитатор поставщиков.

Нужен запущенный стек: `docker compose up --build -d`. Адрес API — переменная API_URL
(по умолчанию http://localhost:8000). Если API недоступен, тесты пропускаются.
Тесты меняют сбои имитатора, поэтому идут строго по очереди. Один прогон ~3 минуты.
"""
import json
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
import pytest

API_URL = os.getenv("API_URL", "http://localhost:8000")
API = f"{API_URL}/api/v1"
EXAMPLES = Path(__file__).resolve().parents[2] / "examples"
FINAL = {"CONFIRMED", "CANCELLED", "FAILED"}


def _api_is_up() -> bool:
    try:
        return httpx.get(f"{API_URL}/health", timeout=2).status_code == 200
    except httpx.HTTPError:
        return False


pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not _api_is_up(), reason=f"API {API_URL} недоступен: запустите docker compose up -d"),
]


@pytest.fixture(scope="module")
def http():
    with httpx.Client(base_url=API, timeout=10) as client:
        yield client


def wait_idle(http, timeout=120) -> None:
    """Ждём, пока у оркестратора не останется незавершённых заказов.

    Сбои имитатора общие: заказ, который ещё бронируется в фоне, «съел» бы сбой следующего теста.
    """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        trips = http.get("/trips", params={"limit": 100}).json()
        if not any(t["status"] in ("NEW", "IN_PROGRESS", "COMPENSATING") for t in trips):
            return
        time.sleep(0.5)
    raise AssertionError("у оркестратора остались незавершённые заказы")


@pytest.fixture(autouse=True)
def clean_stack(http):
    http.post("/demo/reset-faults")
    wait_idle(http)
    yield
    http.post("/demo/reset-faults")


def trip_body(name="trip.json") -> dict:
    return json.loads((EXAMPLES / name).read_text(encoding="utf-8"))


def create(http, body=None, key=None):
    key = key or f"test-{uuid.uuid4()}"
    return http.post("/trips", json=body or trip_body(), headers={"Idempotency-Key": key})


def wait_final(http, trip_id, timeout=90) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        trip = http.get(f"/trips/{trip_id}").json()
        if trip["status"] in FINAL:
            return trip
        time.sleep(0.5)
    raise AssertionError(f"заказ {trip_id} не завершился за {timeout} с: {trip['status']}")


def wait_status(http, trip_id, statuses, timeout=30) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        trip = http.get(f"/trips/{trip_id}").json()
        if trip["status"] in statuses:
            return trip
        time.sleep(0.3)
    raise AssertionError(f"заказ {trip_id} не дошёл до {statuses}")


def steps(trip) -> dict:
    return {s["type"]: s["status"] for s in trip["steps"]}


def reservations(http, trip_id) -> dict:
    data = http.get("/demo/supplier-reservations").json()
    return {kind: [i for i in v["items"] if i["tripId"] == trip_id] for kind, v in data.items()}


def fault(http, supplier, mode, count=1):
    assert http.post("/demo/faults", json={"supplier": supplier, "mode": mode, "count": count}).status_code == 200


# ---------------------------------------------------------------- создание и идемпотентность

def test_create_and_confirm(http):
    r = create(http)
    assert r.status_code == 202
    created = r.json()
    assert created["status"] == "NEW" and created["duplicate"] is False

    trip = wait_final(http, created["tripId"])
    assert trip["status"] == "CONFIRMED"
    assert [s["type"] for s in trip["steps"]] == ["flight", "hotel", "insurance", "transfer"]
    assert all(s["status"] == "CONFIRMED" and s["bookingRef"] for s in trip["steps"])
    assert trip["customer"]["email"] == "ivan@example.com"

    events = http.get(f"/trips/{created['tripId']}/events").json()
    assert events[0]["event"] == "CREATED" and events[-1]["event"] == "CONFIRMED"
    assert [e["step"] for e in events if e["event"] == "book"] == ["flight", "hotel", "insurance", "transfer"]
    assert all(e["details"].startswith("CONFIRMED") for e in events if e["event"] == "book")


def test_repeat_with_same_key_returns_same_trip(http):
    key = f"test-{uuid.uuid4()}"
    first = create(http, key=key)
    second = create(http, key=key)
    assert (first.status_code, second.status_code) == (202, 200)
    assert second.json()["tripId"] == first.json()["tripId"]
    assert second.json()["duplicate"] is True

    trip_id = first.json()["tripId"]
    wait_final(http, trip_id)
    listed = [t for t in http.get("/trips", params={"limit": 100}).json() if t["idempotencyKey"] == key]
    assert len(listed) == 1
    assert {k: len(v) for k, v in reservations(http, trip_id).items()} == dict.fromkeys(
        ("flight", "hotel", "insurance", "transfer"), 1)


def test_parallel_requests_with_same_key_create_one_trip(http):
    key = f"test-{uuid.uuid4()}"
    body = trip_body()

    def send(_):
        with httpx.Client(base_url=API, timeout=10) as c:
            return c.post("/trips", json=body, headers={"Idempotency-Key": key})

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(send, range(8)))
    codes = sorted(r.status_code for r in results)
    assert codes == [200] * 7 + [202]
    assert len({r.json()["tripId"] for r in results}) == 1
    wait_final(http, results[0].json()["tripId"])


def test_same_key_different_body_is_409(http):
    key = f"test-{uuid.uuid4()}"
    assert create(http, key=key).status_code == 202
    other = trip_body()
    other["insurance"]["plan"] = "premium"
    r = create(http, body=other, key=key)
    assert r.status_code == 409
    assert "Idempotency-Key" in r.json()["detail"]


@pytest.mark.parametrize("headers", [{}, {"Idempotency-Key": "short"}, {"Idempotency-Key": "x" * 129}])
def test_bad_idempotency_key_is_400(http, headers):
    assert http.post("/trips", json=trip_body(), headers=headers).status_code == 400


@pytest.mark.parametrize("mutate", [
    lambda b: [b.pop(k) for k in ("flight", "hotel", "insurance", "transfer")],
    lambda b: b["hotel"].update(checkOut="2026-12-19"),
    lambda b: b["hotel"].update(alternativeHotelIds=["H-101"]),
    lambda b: b.update(unexpected=True),
])
def test_invalid_body_is_422(http, mutate):
    body = trip_body()
    mutate(body)
    assert create(http, body=body).status_code == 422


@pytest.mark.parametrize("method, path", [
    ("GET", "/trips/{id}"), ("GET", "/trips/{id}/events"),
    ("POST", "/trips/{id}/cancel"), ("POST", "/trips/{id}/retry-compensation"),
])
def test_unknown_trip_is_404(http, method, path):
    assert http.request(method, path.format(id=uuid.uuid4())).status_code == 404


def test_malformed_trip_id_is_422(http):
    assert http.get("/trips/not-a-uuid").status_code == 422


# ---------------------------------------------------------------- сбои поставщиков

def test_hotel_reject_switches_to_alternative(http):
    fault(http, "HOTEL", "reject", 1)
    trip = wait_final(http, create(http).json()["tripId"])
    assert trip["status"] == "CONFIRMED"
    hotel = next(s for s in trip["steps"] if s["type"] == "hotel")
    assert hotel["details"]["hotelId"] == "H-102"
    assert hotel["note"] == "замена: H-101 -> H-102"
    statuses = sorted(i["status"] for i in reservations(http, trip["tripId"])["hotel"])
    assert statuses == ["CONFIRMED", "REJECTED"]


def test_hotel_reject_without_alternative_compensates(http):
    fault(http, "HOTEL", "reject", -1)
    trip = wait_final(http, create(http, body=trip_body("trip-no-alternative.json")).json()["tripId"])
    assert trip["status"] == "CANCELLED"
    assert steps(trip) == {"flight": "CANCELLED", "hotel": "FAILED", "insurance": "CANCELLED", "transfer": "CANCELLED"}
    res = reservations(http, trip["tripId"])
    assert [i["status"] for i in res["flight"]] == ["CANCELLED"]
    assert res["insurance"] == [] and res["transfer"] == []
    events = http.get(f"/trips/{trip['tripId']}/events").json()
    assert [(e["step"], e["details"]) for e in events if e["event"] == "cancel"] == [("flight", "CANCELLED")]


def test_timeout_is_resolved_without_double_booking(http):
    fault(http, "INSURANCE", "timeout", 1)
    trip = wait_final(http, create(http).json()["tripId"])
    assert trip["status"] == "CONFIRMED"
    events = [e for e in http.get(f"/trips/{trip['tripId']}/events").json() if e["step"] == "insurance"]
    assert events[0]["event"] == "book" and events[0]["details"] == "UNKNOWN timeout"
    assert any(e["event"] == "check" and e["details"].startswith("CONFIRMED") for e in events)
    assert len(reservations(http, trip["tripId"])["insurance"]) == 1


def test_server_error_is_retried(http):
    fault(http, "FLIGHT", "error500", 1)
    trip = wait_final(http, create(http).json()["tripId"])
    assert trip["status"] == "CONFIRMED"
    flight = next(s for s in trip["steps"] if s["type"] == "flight")
    assert flight["attempts"] == 2
    assert len(reservations(http, trip["tripId"])["flight"]) == 1


# ---------------------------------------------------------------- отмена

def test_client_cancel_mid_trip(http):
    fault(http, "TRANSFER", "slow", 1)
    trip_id = create(http).json()["tripId"]
    wait_status(http, trip_id, {"IN_PROGRESS"})
    time.sleep(3)
    r = http.post(f"/trips/{trip_id}/cancel")
    assert r.status_code == 202 and r.json()["cancelRequested"] is True

    trip = wait_final(http, trip_id)
    assert trip["status"] == "CANCELLED"
    assert set(steps(trip).values()) == {"CANCELLED"}
    assert all(i["status"] == "CANCELLED" for items in reservations(http, trip_id).values() for i in items)
    assert http.post(f"/trips/{trip_id}/cancel").status_code == 409


def test_cancel_confirmed_trip(http):
    trip_id = create(http).json()["tripId"]
    assert wait_final(http, trip_id)["status"] == "CONFIRMED"
    assert http.post(f"/trips/{trip_id}/cancel").status_code == 202
    # CONFIRMED тоже итоговый статус, поэтому ждём именно CANCELLED
    trip = wait_status(http, trip_id, {"CANCELLED", "FAILED"}, timeout=60)
    assert trip["status"] == "CANCELLED"
    cancels = [e["step"] for e in http.get(f"/trips/{trip_id}/events").json() if e["event"] == "cancel"]
    assert cancels == ["transfer", "insurance", "hotel", "flight"]


def test_failed_compensation_and_manual_retry(http):
    fault(http, "HOTEL", "reject", -1)
    fault(http, "FLIGHT", "cancel_error", -1)
    trip_id = create(http, body=trip_body("trip-no-alternative.json")).json()["tripId"]
    trip = wait_final(http, trip_id, timeout=120)
    assert trip["status"] == "FAILED"
    assert steps(trip)["flight"] == "CANCELLING"

    http.post("/demo/reset-faults")
    r = http.post(f"/trips/{trip_id}/retry-compensation")
    assert r.status_code == 202 and r.json()["status"] == "COMPENSATING"
    trip = wait_final(http, trip_id)
    assert trip["status"] == "CANCELLED"
    assert [i["status"] for i in reservations(http, trip_id)["flight"]] == ["CANCELLED"]
    assert http.post(f"/trips/{trip_id}/retry-compensation").status_code == 409


def test_retry_compensation_needs_failed_status(http):
    trip_id = create(http).json()["tripId"]
    assert http.post(f"/trips/{trip_id}/retry-compensation").status_code == 409
    wait_final(http, trip_id)


# ---------------------------------------------------------------- служебное

def test_list_trips_limit(http):
    assert len(http.get("/trips", params={"limit": 1}).json()) <= 1
    assert len(http.get("/trips", params={"limit": 1000}).json()) <= 100


def test_demo_fault_validation(http):
    assert http.post("/demo/faults", json={"supplier": "HOTEL", "mode": "explode"}).status_code == 422
    assert http.post("/demo/faults", json={"supplier": "TRAIN", "mode": "reject"}).status_code == 422
