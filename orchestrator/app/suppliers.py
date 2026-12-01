"""HTTP-клиент к поставщикам (имитаторам). Все ответы приводятся к SupplierResult."""
import uuid
from dataclasses import dataclass
from typing import Any

import httpx

from . import config


@dataclass
class SupplierResult:
    # confirmed | rejected | pending | not_found | cancelled | transient
    kind: str
    booking_ref: str | None = None
    reason: str | None = None


_STATUS_MAP = {
    "CONFIRMED": "confirmed",
    "REJECTED": "rejected",
    "PENDING": "pending",
    "NOT_FOUND": "not_found",
    "CANCELLED": "cancelled",
}


class SupplierClient:
    def __init__(self) -> None:
        self.http = httpx.AsyncClient(
            base_url=config.SUPPLIER_URL,
            timeout=httpx.Timeout(config.SUPPLIER_TIMEOUT, connect=2.0),
        )

    async def close(self) -> None:
        await self.http.aclose()

    @staticmethod
    def _base(step_type: str) -> str:
        return f"/suppliers/{step_type.lower()}/reservations"

    async def reserve(self, step_type: str, request_id: str, order_id: uuid.UUID, details: dict) -> SupplierResult:
        body = {"requestId": str(request_id), "tripId": str(order_id), "details": details}
        return await self._call("POST", self._base(step_type), json=body)

    async def status(self, step_type: str, request_id: str) -> SupplierResult:
        return await self._call("GET", f"{self._base(step_type)}/{request_id}")

    async def cancel(self, step_type: str, request_id: str) -> SupplierResult:
        return await self._call("POST", f"{self._base(step_type)}/{request_id}/cancel")

    async def _call(self, method: str, url: str, **kwargs: Any) -> SupplierResult:
        try:
            resp = await self.http.request(method, url, **kwargs)
        except httpx.TimeoutException:
            # Важно: таймаут != отказ. Бронь могла пройти, просто ответ не дошёл.
            return SupplierResult("transient", reason="timeout")
        except httpx.HTTPError as exc:
            return SupplierResult("transient", reason=f"network error: {exc.__class__.__name__}")

        if resp.status_code >= 500:
            return SupplierResult("transient", reason=f"HTTP {resp.status_code}")
        try:
            data = resp.json()
        except ValueError:
            return SupplierResult("transient", reason="invalid JSON")

        kind = _STATUS_MAP.get(data.get("status"))
        if kind is None:
            return SupplierResult("transient", reason=f"unexpected answer: {data}")
        return SupplierResult(kind, booking_ref=data.get("bookingRef"), reason=data.get("reason"))
