# Т-Путешествия: оркестратор составного бронирования

Оркестратор (saga) бронирует поездку из 4 компонентов: авиабилет → гостиница → страховка → трансфер.
Состояние хранится в PostgreSQL, поставщики имитируются.

API пишет заказ и задание в таблицу `outbox` одной транзакцией (transactional outbox).
Воркер публикует задания из `outbox` в RabbitMQ, забирает их из очереди и выполняет шаги саги;
следующий шаг снова ставится в `outbox`. Дубли сообщений отсеиваются по номеру шага (`step_seq`).

## Структура

```
schema.sql                  схема БД: orders, order_items, saga_steps, outbox
orchestrator/app/
  main.py                   FastAPI-приложение (REST API)
  api.py                    эндпоинты; заказ + задание в outbox одной транзакцией
  worker.py                 воркер: outbox -> RabbitMQ -> шаг саги; подстраховка зависших заказов
  saga.py                   машина состояний: шаги, ретраи, компенсация, восстановление
  suppliers.py              HTTP-клиент к поставщикам (таймауты, разбор ответов)
  db.py                     пул asyncpg, запись позиции и журнала одной транзакцией
  models.py                 Pydantic-модели запросов
  config.py                 настройки через переменные окружения
orchestrator/tests/
  test_saga.py              сага на поддельных БД и поставщике (без сети)
  test_models.py            валидация тела запроса
  test_suppliers_client.py  разбор ответов поставщиков
  test_worker.py            формат сообщений очереди
  test_api_integration.py   API + Postgres + имитатор (нужен docker compose)
  test_outbox_integration.py  outbox, дубли сообщений, падение воркера (нужен docker compose)
  fakes.py                  поддельные БД и поставщик
suppliers/main.py           имитатор 4 поставщиков
suppliers/tests/            тесты имитатора
examples/*.json             примеры тел запросов
docker-compose.yml          postgres + rabbitmq + suppliers + orchestrator (API) + worker
pytest.ini, requirements-dev.txt   настройки и зависимости тестов
```

## Запуск

Нужен [Docker Desktop](https://www.docker.com/products/docker-desktop/) (на Windows — с WSL 2).

```bash
docker compose up --build
```

- Swagger оркестратора: http://localhost:8000/docs
- Swagger имитатора: http://localhost:8001/docs
- Проверка: http://localhost:8000/health (`outboxPending` — сколько заданий ждут отправки в RabbitMQ)
- Панель RabbitMQ: http://localhost:15672, пользователь и пароль `trip`; очередь `saga.steps`
- Postgres снаружи: `localhost:5433`, пользователь, пароль и база `trip`

Схема БД применяется при первом старте Postgres. После изменения `schema.sql` пересоздайте том: `docker compose down -v`.

**Без Docker** (Python 3.12+): поднять Postgres (выполнить `schema.sql`) и RabbitMQ, затем в трёх терминалах:

```bash
cd suppliers && pip install -r requirements.txt && uvicorn main:app --port 8001
```

```bash
cd orchestrator && pip install -r requirements.txt
DATABASE_URL=postgresql://trip:trip@localhost:5433/trip uvicorn app.main:app --port 8000
```

```bash
cd orchestrator
DATABASE_URL=postgresql://trip:trip@localhost:5433/trip RABBITMQ_URL=amqp://trip:trip@localhost:5672/ python -m app.worker
```

В PowerShell переменная задаётся так: `$env:DATABASE_URL = "postgresql://trip:trip@localhost:5433/trip"`.

Настройки оркестратора (переменные окружения) — в `docker-compose.yml` и `orchestrator/app/config.py`.
Внутри Docker сервисы обращаются друг к другу по именам (`http://suppliers:8001`), а не через `localhost`.
Воркеров можно запустить несколько: `docker compose up -d --scale worker=3`. `WORKER_ID` по умолчанию — имя хоста
контейнера, поэтому у каждой копии он свой; задавая его вручную, не давайте двум воркерам один id.

## Тесты

Из корня проекта, Python 3.12+:

```bash
python -m venv .venv
.venv/bin/pip install -r requirements-dev.txt        # Windows: .venv\Scripts\pip
.venv/bin/python -m pytest -m "not integration"      # быстрые: сага, модели, клиент, имитатор (~1 с)
.venv/bin/python -m pytest                           # все, включая интеграционные (~4 мин)
```

Интеграционные тесты (`-m integration`) идут против запущенного `docker compose up -d` по адресу `API_URL`
(по умолчанию `http://localhost:8000`); если API недоступен, они пропускаются. Тесты outbox ходят напрямую
в Postgres (`localhost:5433`) и RabbitMQ (`localhost:5672`) и роняют воркер через `docker compose`.

## API

Базовый путь: `/api/v1`. Полное описание — в Swagger (`/docs`).

| Метод | Путь | Что делает |
|---|---|---|
| POST | `/trips` | Создать заказ. Заголовок `Idempotency-Key` обязателен. `202` новый, `200` повтор (`duplicate: true`), `409` тот же ключ с другим телом, `400` нет ключа |
| GET | `/trips/{id}` | Статус заказа и позиций |
| GET | `/trips/{id}/events` | Журнал заказа: создание, действия `book` / `check` / `cancel` с результатом, итоговый статус |
| GET | `/trips` | Список заказов (`?limit=20`, максимум 100) |
| POST | `/trips/{id}/cancel` | Отмена клиентом (компенсация). `409` в статусах `COMPENSATING`, `CANCELLED`, `FAILED` |
| POST | `/trips/{id}/retry-compensation` | Повтор компенсации для заказа в `FAILED`. `409`, если статус не `FAILED` |

Пример тела `POST /trips` — `examples/trip.json`. `customer` обязателен; из `flight`, `hotel`, `insurance`, `transfer` нужен хотя бы один.

**Статусы заказа:** `NEW`, `IN_PROGRESS`, `CONFIRMED`, `COMPENSATING`, `CANCELLED`, `FAILED` (отмена у поставщика не удалась, нужен ручной разбор).

**Статусы позиции:** `PENDING`, `BOOKING`, `UNKNOWN`, `CONFIRMED`, `FAILED`, `CANCELLING`, `CANCELLED`.

**Типы позиций:** `flight`, `hotel`, `insurance`, `transfer`.
