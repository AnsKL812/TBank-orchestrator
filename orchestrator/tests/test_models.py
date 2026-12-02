"""Валидация тела POST /trips (Pydantic-модели)."""
import copy

import pytest
from pydantic import ValidationError

from app.models import FaultRequest, TripCreate

VALID = {
    "customer": {"name": "Иван Петров", "email": "ivan@example.com"},
    "flight": {"from": "OMS", "to": "LED", "date": "2026-12-20", "passengers": 1},
    "hotel": {"city": "LED", "checkIn": "2026-12-20", "checkOut": "2026-12-25",
              "hotelId": "H-101", "alternativeHotelIds": ["H-102"]},
    "insurance": {"plan": "basic"},
    "transfer": {"from": "LED airport", "to": "hotel"},
}


def body(**changes):
    b = copy.deepcopy(VALID)
    for key, value in changes.items():
        if value is None:
            b.pop(key)
        else:
            b[key] = value
    return b


def test_full_trip_is_valid():
    trip = TripCreate.model_validate(VALID)
    assert trip.flight.from_ == "OMS"
    assert trip.hotel.alternativeHotelIds == ["H-102"]


def test_from_alias_round_trips():
    dumped = TripCreate.model_validate(VALID).model_dump(mode="json", by_alias=True)
    assert dumped["flight"]["from"] == "OMS"
    assert dumped["transfer"]["from"] == "LED airport"


def test_single_component_is_enough():
    trip = TripCreate.model_validate(body(flight=None, hotel=None, transfer=None))
    assert trip.insurance.plan == "basic"


def test_defaults():
    trip = TripCreate.model_validate({"customer": VALID["customer"], "insurance": {},
                                      "flight": {"from": "OMS", "to": "LED", "date": "2026-12-20"}})
    assert trip.insurance.plan == "basic"
    assert trip.flight.passengers == 1


@pytest.mark.parametrize("bad, message", [
    (body(flight=None, hotel=None, insurance=None, transfer=None), "хотя бы один компонент"),
    (body(customer=None), "customer"),
    (body(hotel={**VALID["hotel"], "checkOut": "2026-12-20"}), "checkOut"),
    (body(hotel={**VALID["hotel"], "checkOut": "2026-12-19"}), "checkOut"),
    (body(hotel={**VALID["hotel"], "alternativeHotelIds": ["H-102", "H-102"]}), "не должны повторяться"),
    (body(hotel={**VALID["hotel"], "alternativeHotelIds": ["H-101"]}), "не должны повторяться"),
    (body(hotel={**VALID["hotel"], "alternativeHotelIds": ["A", "B", "C", "D"]}), "alternativeHotelIds"),
    (body(flight={**VALID["flight"], "from": "OMSK"}), "from"),
    (body(flight={**VALID["flight"], "passengers": 0}), "passengers"),
    (body(flight={**VALID["flight"], "passengers": 10}), "passengers"),
    (body(flight={**VALID["flight"], "date": "20.12.2026"}), "date"),
    (body(insurance={"plan": "gold"}), "plan"),
    (body(customer={"name": "", "email": "ivan@example.com"}), "name"),
    (body(extra={"x": 1}), "extra"),
    (body(flight={**VALID["flight"], "seat": "1A"}), "seat"),
])
def test_invalid_bodies_are_rejected(bad, message):
    with pytest.raises(ValidationError) as err:
        TripCreate.model_validate(bad)
    assert message in str(err.value)


@pytest.mark.parametrize("supplier", ["FLIGHT", "HOTEL", "INSURANCE", "TRANSFER"])
def test_fault_request_accepts_suppliers(supplier):
    assert FaultRequest(supplier=supplier, mode="reject").count == 1


@pytest.mark.parametrize("bad", [{"supplier": "hotel", "mode": "reject"}, {"supplier": "HOTEL", "mode": "boom"}])
def test_fault_request_rejects_unknown_values(bad):
    with pytest.raises(ValidationError):
        FaultRequest.model_validate(bad)
