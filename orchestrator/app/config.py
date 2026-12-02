import os
import socket


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, default))


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, default))


DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://trip:trip@localhost:5432/trip")
SUPPLIER_URL = os.getenv("SUPPLIER_URL", "http://localhost:8001")

# Таймаут одного вызова поставщика. Дольше -> считаем «результат неизвестен».
SUPPLIER_TIMEOUT = _float("SUPPLIER_TIMEOUT", 3.0)

# Аренда заказа воркером. Если воркер упал, через столько секунд заказ
# сможет взять другой воркер. Перезапущенный воркер с тем же WORKER_ID
# забирает свои заказы сразу.
LEASE_SECONDS = _float("LEASE_SECONDS", 10.0)
WORKER_ID = os.getenv("WORKER_ID", socket.gethostname())

MAX_ATTEMPTS = _int("MAX_ATTEMPTS", 4)                    # повторы reserve / уточнения статуса
MAX_COMPENSATION_ATTEMPTS = _int("MAX_COMPENSATION_ATTEMPTS", 5)
BACKOFF_BASE = _float("BACKOFF_BASE", 1.0)                # 1, 2, 4, 8 ... секунд
BACKOFF_MAX = _float("BACKOFF_MAX", 8.0)

# Пауза между шагами, чтобы на показе было видно, как шаги проходят по очереди
# (и было время «уронить» оркестратор посреди процесса).
STEP_DELAY = _float("STEP_DELAY", 1.5)

# RabbitMQ и transactional outbox (worker.py)
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://trip:trip@localhost:5672/")
QUEUE_NAME = os.getenv("QUEUE_NAME", "saga.steps")
PREFETCH = _int("PREFETCH", 10)                     # сколько заказов воркер ведёт параллельно
RELAY_INTERVAL = _float("RELAY_INTERVAL", 0.2)      # как часто ретранслятор смотрит в outbox
RELAY_BATCH = _int("RELAY_BATCH", 100)
# Подстраховка: активный заказ без заданий в outbox и без движения столько секунд -> новое задание.
# Нужна, если сообщение потерялось вместе с брокером.
REAPER_INTERVAL = _float("REAPER_INTERVAL", 15.0)
STALE_SECONDS = _float("STALE_SECONDS", 30.0)

CORS_ORIGINS = [o.strip() for o in os.getenv("CORS_ORIGINS", "*").split(",") if o.strip()]
