"""Машина состояний саги: БД и поставщики подменены (fakes.py), сеть и Docker не нужны."""
import pytest

from app import config, saga
from app.suppliers import SupplierResult
from fakes import FakeDB, FakeSupplier, run_order

ALL = ("flight", "hotel", "insurance", "transfer")


@pytest.fixture
def fdb(monkeypatch):
    fake = FakeDB()
    fake.install(monkeypatch)
    monkeypatch.setattr(config, "MAX_ATTEMPTS", 4)
    monkeypatch.setattr(config, "MAX_COMPENSATION_ATTEMPTS", 5)
    return fake


@pytest.fixture
def supplier():
    return FakeSupplier()


def no_open_journal(fdb, oid):
    """Каждая запись book, созданная до вызова поставщика, получила результат."""
    return all(outcome is not None for _, _, outcome in fdb.journal_of(oid))


# ---------------------------------------------------------------- успешный путь

async def test_success_books_every_item_once(fdb, supplier):
    oid = fdb.new_order()
    assert await run_order(fdb, supplier, oid) == "CONFIRMED"
    assert fdb.statuses(oid) == dict.fromkeys(ALL, "CONFIRMED")
    for t in ALL:
        assert len(supplier.booked(t)) == 1
        assert fdb.item(oid, t)["provider_ref"] == supplier.booked(t)[0]["ref"]
        assert fdb.item(oid, t)["attempt_count"] == 1
    assert [a for _, a, _ in fdb.journal_of(oid)] == ["book"] * 4
    assert no_open_journal(fdb, oid)


async def test_items_are_booked_in_fixed_order(fdb, supplier):
    oid = fdb.new_order(types=("transfer", "insurance", "hotel", "flight"))
    await run_order(fdb, supplier, oid)
    assert [t for t, _ in supplier.calls_of("reserve")] == list(ALL)


async def test_new_order_moves_to_in_progress_on_first_step(fdb, supplier):
    oid = fdb.new_order()
    await saga.advance(dict(fdb.orders[oid]), supplier)
    assert fdb.orders[oid]["status"] == "IN_PROGRESS"
    assert fdb.item(oid, "flight")["status"] == "CONFIRMED"


async def test_intent_is_saved_before_supplier_call(fdb, supplier):
    """Сначала BOOKING и запись в журнале, потом вызов поставщика."""
    oid = fdb.new_order(types=("flight",))
    seen = {}

    async def spy_reserve(t, rid, order_id, details):
        seen["status"] = fdb.item(oid, t)["status"]
        seen["journal"] = fdb.journal_of(oid)[-1]
        return SupplierResult("confirmed", booking_ref="FL-1")

    supplier.reserve = spy_reserve
    await run_order(fdb, supplier, oid)
    assert seen == {"status": "BOOKING", "journal": ("flight", "book", None)}


# ---------------------------------------------------------------- отказ гостиницы

async def test_hotel_reject_uses_alternative_with_new_request_id(fdb, supplier):
    supplier.plan_reserve("hotel", "reject")
    oid = fdb.new_order()
    assert await run_order(fdb, supplier, oid) == "CONFIRMED"
    hotel = fdb.item(oid, "hotel")
    assert hotel["details"]["hotelId"] == "H-102"
    assert hotel["request_id"] == f"{oid}:hotel:H-102"
    assert hotel["alternatives"] == []
    assert hotel["note"] == "замена: H-101 -> H-102"
    assert [b["status"] for b in supplier.booked("hotel")] == ["REJECTED", "CONFIRMED"]
    assert ("hotel", "book", "REJECTED NO_AVAILABILITY; замена H-101 -> H-102") in fdb.journal_of(oid)


async def test_all_alternatives_rejected_compensates(fdb, supplier):
    supplier.plan_reserve("hotel", "reject", "reject", "reject")
    oid = fdb.new_order(alternatives=("H-102", "H-103"))
    assert await run_order(fdb, supplier, oid) == "CANCELLED"
    assert len(supplier.booked("hotel")) == 3
    assert fdb.item(oid, "flight")["status"] == "CANCELLED"


async def test_hotel_reject_without_alternative_cancels_confirmed_items(fdb, supplier):
    supplier.plan_reserve("hotel", "reject")
    oid = fdb.new_order(alternatives=())
    assert await run_order(fdb, supplier, oid) == "CANCELLED"
    assert fdb.statuses(oid) == {"flight": "CANCELLED", "hotel": "FAILED",
                                 "insurance": "CANCELLED", "transfer": "CANCELLED"}
    assert supplier.booked("flight")[0]["status"] == "CANCELLED"
    assert supplier.booked("insurance") == [] and supplier.booked("transfer") == []
    assert fdb.item(oid, "insurance")["note"] == "не бронировалась"
    assert [t for t, _ in supplier.calls_of("cancel")] == ["flight"]


async def test_first_item_rejected_nothing_to_cancel(fdb, supplier):
    supplier.plan_reserve("flight", "reject")
    oid = fdb.new_order()
    assert await run_order(fdb, supplier, oid) == "CANCELLED"
    assert supplier.calls_of("cancel") == []
    assert fdb.item(oid, "flight")["status"] == "FAILED"


# ---------------------------------------------------------------- таймауты и неоднозначные ответы

async def test_timeout_checks_status_instead_of_rebooking(fdb, supplier):
    supplier.plan_reserve("insurance", "timeout")
    oid = fdb.new_order()
    assert await run_order(fdb, supplier, oid) == "CONFIRMED"
    rid = f"{oid}:insurance"
    assert supplier.calls_of("reserve").count(("insurance", rid)) == 1
    assert ("insurance", rid) in supplier.calls_of("status")
    assert len(supplier.booked("insurance")) == 1
    assert [(a, o.split()[0]) for t, a, o in fdb.journal_of(oid) if t == "insurance"] == [
        ("book", "UNKNOWN"), ("check", "CONFIRMED")]


async def test_server_error_resends_with_same_request_id(fdb, supplier):
    supplier.plan_reserve("flight", "error")
    oid = fdb.new_order()
    assert await run_order(fdb, supplier, oid) == "CONFIRMED"
    rid = f"{oid}:flight"
    assert supplier.calls_of("reserve")[:2] == [("flight", rid), ("flight", rid)]
    assert fdb.item(oid, "flight")["attempt_count"] == 2
    assert len(supplier.booked("flight")) == 1


async def test_pending_answer_resolves_after_checks(fdb, supplier):
    supplier.plan_reserve("transfer", "pending")
    oid = fdb.new_order()
    assert await run_order(fdb, supplier, oid) == "CONFIRMED"
    assert len(supplier.calls_of("status")) == 2
    assert fdb.item(oid, "transfer")["check_count"] == 0


async def test_pending_forever_gives_up_and_cancels_unknown_item(fdb, supplier):
    supplier.plan_reserve("hotel", "pending_forever")
    oid = fdb.new_order()
    assert await run_order(fdb, supplier, oid) == "CANCELLED"
    hotel = fdb.item(oid, "hotel")
    assert hotel["status"] == "CANCELLED"
    assert hotel["check_count"] == config.MAX_ATTEMPTS + 1
    assert supplier.booked("hotel")[0]["status"] == "CANCELLED"
    assert [t for t, _ in supplier.calls_of("cancel")] == ["hotel", "flight"]


async def test_unreachable_supplier_gives_up_after_max_attempts(fdb, supplier):
    supplier.plan_reserve("insurance", *["error"] * 20)
    oid = fdb.new_order()
    assert await run_order(fdb, supplier, oid) == "CANCELLED"
    ins = fdb.item(oid, "insurance")
    assert ins["status"] == "FAILED"
    assert ins["attempt_count"] == config.MAX_ATTEMPTS
    assert ins["last_error"] == "supplier unreachable"
    assert fdb.statuses(oid)["flight"] == fdb.statuses(oid)["hotel"] == "CANCELLED"


# ---------------------------------------------------------------- рестарт посреди процесса

async def test_restart_before_request_reached_supplier(fdb, supplier):
    oid = fdb.new_order()
    fdb.orders[oid]["status"] = "IN_PROGRESS"
    fdb.item(oid, "flight").update(status="BOOKING", attempt_count=1)
    assert await run_order(fdb, supplier, oid) == "CONFIRMED"
    assert supplier.calls[0] == ("status", "flight", f"{oid}:flight")
    assert supplier.calls[1] == ("reserve", "flight", f"{oid}:flight")
    assert len(supplier.booked("flight")) == 1


async def test_restart_after_supplier_confirmed(fdb, supplier):
    oid = fdb.new_order()
    fdb.orders[oid]["status"] = "IN_PROGRESS"
    fdb.item(oid, "flight").update(status="BOOKING", attempt_count=1)
    await supplier.reserve("flight", f"{oid}:flight", oid, {})   # запрос дошёл, ответ потерян
    supplier.calls.clear()
    assert await run_order(fdb, supplier, oid) == "CONFIRMED"
    assert ("flight", f"{oid}:flight") not in supplier.calls_of("reserve")
    assert len(supplier.booked("flight")) == 1


async def test_restart_during_compensation_continues_cancelling(fdb, supplier):
    oid = fdb.new_order()
    fdb.orders[oid]["status"] = "COMPENSATING"
    for t in ("flight", "hotel"):
        await supplier.reserve(t, f"{oid}:{t}", oid, {})
        fdb.item(oid, t).update(status="CONFIRMED")
    fdb.item(oid, "hotel")["status"] = "CANCELLING"
    assert await run_order(fdb, supplier, oid) == "CANCELLED"
    assert [b["status"] for b in supplier.bookings.values()] == ["CANCELLED", "CANCELLED"]


# ---------------------------------------------------------------- отмена клиентом

async def test_client_cancel_in_progress_cancels_in_reverse_order(fdb, supplier):
    oid = fdb.new_order()

    def cancel_after_two(step):
        if step == 2:
            fdb.orders[oid]["cancel_requested"] = True

    assert await run_order(fdb, supplier, oid, before_step=cancel_after_two) == "CANCELLED"
    assert [t for t, _ in supplier.calls_of("cancel")] == ["hotel", "flight"]
    assert fdb.statuses(oid) == dict.fromkeys(ALL, "CANCELLED")


async def test_client_cancel_confirmed_order(fdb, supplier):
    oid = fdb.new_order()
    assert await run_order(fdb, supplier, oid) == "CONFIRMED"
    fdb.orders[oid]["cancel_requested"] = True
    assert await run_order(fdb, supplier, oid) == "CANCELLED"
    assert [t for t, _ in supplier.calls_of("cancel")] == ["transfer", "insurance", "hotel", "flight"]
    assert all(b["status"] == "CANCELLED" for b in supplier.bookings.values())


async def test_cancel_of_new_order_books_nothing(fdb, supplier):
    oid = fdb.new_order()
    fdb.orders[oid]["cancel_requested"] = True
    assert await run_order(fdb, supplier, oid) == "CANCELLED"
    assert supplier.calls == []


# ---------------------------------------------------------------- неудачная компенсация

async def test_cancel_failing_forever_ends_in_failed(fdb, supplier):
    supplier.plan_reserve("hotel", "reject")
    supplier.plan_cancel("flight", *["error"] * 10)
    oid = fdb.new_order(alternatives=())
    assert await run_order(fdb, supplier, oid) == "FAILED"
    flight = fdb.item(oid, "flight")
    assert flight["status"] == "CANCELLING"
    assert flight["compensation_attempts"] == config.MAX_COMPENSATION_ATTEMPTS
    cancels = [o for t, a, o in fdb.journal_of(oid) if a == "cancel"]
    assert len(cancels) == config.MAX_COMPENSATION_ATTEMPTS
    assert cancels[-1].endswith("нужен ручной разбор")


async def test_retry_after_failed_finishes_cancellation(fdb, supplier):
    """То, что делает POST /trips/{id}/retry-compensation: COMPENSATING + обнулить счётчики."""
    supplier.plan_reserve("hotel", "reject")
    supplier.plan_cancel("flight", *["error"] * config.MAX_COMPENSATION_ATTEMPTS)
    oid = fdb.new_order(alternatives=())
    assert await run_order(fdb, supplier, oid) == "FAILED"

    fdb.orders[oid]["status"] = "COMPENSATING"
    fdb.item(oid, "flight")["compensation_attempts"] = 0
    assert await run_order(fdb, supplier, oid) == "CANCELLED"
    assert supplier.booked("flight")[0]["status"] == "CANCELLED"


async def test_cancel_of_booking_that_never_reached_supplier(fdb, supplier):
    oid = fdb.new_order()
    fdb.orders[oid]["status"] = "COMPENSATING"
    fdb.item(oid, "flight").update(status="UNKNOWN")
    assert await run_order(fdb, supplier, oid) == "CANCELLED"
    assert ("flight", "cancel", "NOT_FOUND") in fdb.journal_of(oid)


# ---------------------------------------------------------------- мелочи

@pytest.mark.parametrize("n, low, high", [(1, 1.0, 1.3), (2, 2.0, 2.3), (3, 4.0, 4.3), (4, 8.0, 8.3), (10, 8.0, 8.3)])
def test_backoff_grows_and_is_capped(monkeypatch, n, low, high):
    monkeypatch.setattr(config, "BACKOFF_BASE", 1.0)
    monkeypatch.setattr(config, "BACKOFF_MAX", 8.0)
    assert low <= saga.backoff(n) <= high


@pytest.mark.parametrize("res, text", [
    (SupplierResult("confirmed", booking_ref="FL-1"), "CONFIRMED FL-1"),
    (SupplierResult("rejected", reason="NO_AVAILABILITY"), "REJECTED NO_AVAILABILITY"),
    (SupplierResult("cancelled"), "CANCELLED"),
    (SupplierResult("not_found"), "NOT_FOUND"),
    (SupplierResult("transient", reason="timeout"), "UNKNOWN timeout"),
    (SupplierResult("pending"), "UNKNOWN pending"),
])
def test_outcome_text(res, text):
    assert saga.outcome(res) == text
