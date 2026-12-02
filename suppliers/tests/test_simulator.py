"""Имитатор поставщиков: идемпотентность, режимы сбоев, отмена, управление."""
import time

import pytest
from fastapi.testclient import TestClient

import main

client = TestClient(main.app)


def reserve(kind="hotel", rid="r-1", trip="t-1"):
    return client.post(f"/suppliers/{kind}/reservations", json={"requestId": rid, "tripId": trip, "details": {}})


def fault(supplier, mode, count=1):
    return client.post("/_control/faults", json={"supplier": supplier, "mode": mode, "count": count})


def test_reserve_confirms():
    r = reserve()
    assert r.status_code == 200
    assert r.json()["status"] == "CONFIRMED"
    assert r.json()["bookingRef"].startswith("HT-")


def test_same_request_id_returns_same_booking():
    first = reserve(rid="r-1").json()
    second = reserve(rid="r-1").json()
    assert first == second
    assert len(main.reservations["hotel"]) == 1


def test_different_request_ids_are_different_bookings():
    reserve(rid="r-1")
    reserve(rid="r-2")
    assert len(main.reservations["hotel"]) == 2


def test_unknown_supplier_is_404():
    assert reserve(kind="train").status_code == 404


def test_reject_mode_returns_422_and_turns_itself_off():
    fault("HOTEL", "reject", 1)
    r = reserve(rid="r-1")
    assert r.status_code == 422
    assert r.json() == {"requestId": "r-1", "status": "REJECTED", "bookingRef": None, "reason": "NO_AVAILABILITY"}
    assert main.faults["hotel"] == {"mode": "ok", "count": 0}
    assert reserve(rid="r-2").status_code == 200


def test_reject_is_remembered_for_same_request_id():
    fault("HOTEL", "reject", 1)
    reserve(rid="r-1")
    assert reserve(rid="r-1").status_code == 422


def test_permanent_fault_stays_on():
    fault("FLIGHT", "reject", -1)
    for i in range(3):
        assert reserve(kind="flight", rid=f"r-{i}").status_code == 422
    assert main.faults["flight"]["mode"] == "reject"


def test_error500_creates_nothing():
    fault("INSURANCE", "error500")
    assert reserve(kind="insurance").status_code == 500
    assert main.reservations["insurance"] == {}
    assert reserve(kind="insurance").status_code == 200


def test_timeout_mode_still_creates_booking():
    fault("INSURANCE", "timeout")
    reserve(kind="insurance", rid="r-1")
    status = client.get("/suppliers/insurance/reservations/r-1").json()
    assert status["status"] == "CONFIRMED"


def test_timeout_mode_actually_sleeps(monkeypatch):
    monkeypatch.setattr(main, "TIMEOUT_SLEEP", 0.3)
    fault("INSURANCE", "timeout")
    started = time.monotonic()
    reserve(kind="insurance")
    assert time.monotonic() - started >= 0.3


def test_ambiguous_is_pending_then_confirmed(monkeypatch):
    monkeypatch.setattr(main, "AMBIGUOUS_SECONDS", 60)
    fault("TRANSFER", "ambiguous")
    r = reserve(kind="transfer", rid="r-1")
    assert r.status_code == 202 and r.json()["status"] == "PENDING"
    assert client.get("/suppliers/transfer/reservations/r-1").json()["status"] == "PENDING"
    main.reservations["transfer"]["r-1"]["resolveAt"] = 0
    assert client.get("/suppliers/transfer/reservations/r-1").json()["status"] == "CONFIRMED"


def test_status_of_unknown_reservation_is_not_found():
    r = client.get("/suppliers/hotel/reservations/nope")
    assert r.status_code == 404 and r.json()["status"] == "NOT_FOUND"


def test_cancel_is_idempotent():
    reserve(rid="r-1")
    assert client.post("/suppliers/hotel/reservations/r-1/cancel").json()["status"] == "CANCELLED"
    assert client.post("/suppliers/hotel/reservations/r-1/cancel").json()["status"] == "CANCELLED"


def test_cancel_unknown_is_404():
    assert client.post("/suppliers/hotel/reservations/nope/cancel").status_code == 404


def test_cancel_error_affects_only_cancel():
    fault("FLIGHT", "cancel_error", -1)
    assert reserve(kind="flight", rid="r-1").status_code == 200
    assert client.post("/suppliers/flight/reservations/r-1/cancel").status_code == 500
    assert main.reservations["flight"]["r-1"]["status"] == "CONFIRMED"


def test_reserve_faults_do_not_affect_cancel():
    reserve(rid="r-1")
    fault("HOTEL", "reject", 1)
    assert client.post("/suppliers/hotel/reservations/r-1/cancel").status_code == 200
    assert main.faults["hotel"]["mode"] == "reject"


@pytest.mark.parametrize("mode", ["reject", "timeout", "error500", "ambiguous", "slow", "cancel_error"])
def test_fault_modes_are_accepted(mode):
    assert fault("HOTEL", mode, 2).json()["hotel"] == {"mode": mode, "count": 2}


def test_ok_mode_clears_fault():
    fault("HOTEL", "reject", -1)
    assert fault("HOTEL", "ok", 5).json()["hotel"] == {"mode": "ok", "count": 0}


def test_unknown_fault_mode_is_422():
    assert fault("HOTEL", "explode").status_code == 422


def test_reset_faults():
    fault("HOTEL", "reject", -1)
    fault("FLIGHT", "timeout", -1)
    faults = client.post("/_control/reset-faults").json()
    assert all(f == {"mode": "ok", "count": 0} for f in faults.values())


def test_reservations_listing_filters_by_trip():
    reserve(kind="hotel", rid="a", trip="t-1")
    reserve(kind="flight", rid="b", trip="t-2")
    all_res = client.get("/_control/reservations").json()
    assert all_res["hotel"]["total"] == 1 and all_res["flight"]["total"] == 1
    only = client.get("/_control/reservations", params={"tripId": "t-1"}).json()
    assert only["hotel"]["total"] == 1 and only["flight"]["total"] == 0
    assert only["hotel"]["items"][0]["tripId"] == "t-1"
