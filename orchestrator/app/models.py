import datetime as dt
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class _Model(BaseModel):
    # populate_by_name: поле from_ можно передать как "from" (JSON) или from_ (Python)
    model_config = ConfigDict(populate_by_name=True, extra="forbid")


class Customer(_Model):
    name: str = Field(min_length=1, max_length=200)
    email: str = Field(min_length=3, max_length=200)


class FlightRequest(_Model):
    from_: str = Field(alias="from", min_length=3, max_length=3, examples=["OMS"])
    to: str = Field(min_length=3, max_length=3, examples=["LED"])
    date: dt.date
    passengers: int = Field(1, ge=1, le=9)


class HotelRequest(_Model):
    city: str
    checkIn: dt.date
    checkOut: dt.date
    hotelId: str
    # Запасные гостиницы на случай отказа (пробуются по порядку)
    alternativeHotelIds: list[str] = Field(default_factory=list, max_length=3)

    @model_validator(mode="after")
    def _dates(self) -> "HotelRequest":
        if self.checkOut <= self.checkIn:
            raise ValueError("checkOut должен быть позже checkIn")
        # request_id замены = order_id:hotel:<hotelId>, поэтому гостиницы не должны повторяться
        ids = [self.hotelId, *self.alternativeHotelIds]
        if len(set(ids)) != len(ids):
            raise ValueError("hotelId и alternativeHotelIds не должны повторяться")
        return self


class InsuranceRequest(_Model):
    plan: Literal["basic", "standard", "premium"] = "basic"


class TransferRequest(_Model):
    from_: str = Field(alias="from")
    to: str


class TripCreate(_Model):
    customer: Customer
    flight: FlightRequest | None = None
    hotel: HotelRequest | None = None
    insurance: InsuranceRequest | None = None
    transfer: TransferRequest | None = None

    @model_validator(mode="after")
    def _not_empty(self) -> "TripCreate":
        if not any([self.flight, self.hotel, self.insurance, self.transfer]):
            raise ValueError("В поездке должен быть хотя бы один компонент")
        return self


class TripCreated(BaseModel):
    tripId: str
    status: str
    duplicate: bool


class FaultRequest(BaseModel):
    supplier: Literal["FLIGHT", "HOTEL", "INSURANCE", "TRANSFER"]
    mode: Literal["ok", "reject", "timeout", "error500", "ambiguous", "slow", "cancel_error"]
    count: int = Field(1, description="На сколько следующих вызовов; -1 = пока не выключат")
