# Т-Путешествия: оркестратор составного бронирования

Оркестратор (saga) бронирует поездку из 4 компонентов: авиабилет → гостиница → страховка → трансфер.
Состояние каждого шага хранится в PostgreSQL, поэтому после рестарта процесс продолжается.
При отказе оркестратор ищет замену гостиницы или отменяет уже подтверждённые брони.
Повторный запрос с тем же `Idempotency-Key` не создаёт второй заказ.
Реальных платежей и бронирований нет: поставщики имитируются.

## Структура

```
schema.sql                  схема БД: orders, order_items, saga_steps
orchestrator/app/
  main.py                   FastAPI-приложение, запуск воркера саги (lifespan)
  api.py                    REST API для фронта + /demo/* для показа
  saga.py                   машина состояний: шаги, ретраи, компенсация, восстановление
  suppliers.py              HTTP-клиент к поставщикам (таймауты, разбор ответов)
  db.py                     пул asyncpg, запись шага + событий одной транзакцией
  models.py                 Pydantic-модели запросов
  config.py                 настройки через переменные окружения
suppliers/main.py           имитатор 4 поставщиков с режимами сбоев
examples/*.json             тела запросов для показа
docker-compose.yml          postgres + suppliers + orchestrator (локально)
```

## Запуск

```bash
docker compose up --build
```

- Swagger оркестратора: http://localhost:8000/docs
- Swagger имитатора: http://localhost:8001/docs
- Проверка: `curl localhost:8000/health`

Схема БД применяется при первом старте Postgres. Если вы поменяли `schema.sql`, пересоздайте том: `docker compose down -v`.

Без Docker: поднять Postgres, выполнить `schema.sql`, затем
```bash
cd suppliers && pip install -r requirements.txt && uvicorn main:app --port 8001
cd orchestrator && pip install -r requirements.txt && uvicorn app.main:app --port 8000
```

## Windows

**Что поставить**
1. [Docker Desktop](https://www.docker.com/products/docker-desktop/) с бэкендом WSL 2. Установщик предложит включить WSL. Если Docker пишет про виртуализацию, включите VT-x/AMD-V в BIOS.
2. Git for Windows (если проект хранится в git).
3. Python 3.12 нужен только для запуска без Docker.

**Запуск** (PowerShell, из папки проекта):
```powershell
docker compose up --build
```
Swagger: http://localhost:8000/docs. Через него можно делать всё мышкой: в `POST /api/v1/trips` нажать «Try it out», вставить JSON из `examples\trip.json` и указать `Idempotency-Key`.

**Сценарии показа одной командой** (во втором окне PowerShell):
```powershell
powershell -ExecutionPolicy Bypass -File .\demo.ps1 success
powershell -ExecutionPolicy Bypass -File .\demo.ps1 reject
powershell -ExecutionPolicy Bypass -File .\demo.ps1 alternative
powershell -ExecutionPolicy Bypass -File .\demo.ps1 duplicate
powershell -ExecutionPolicy Bypass -File .\demo.ps1 timeout
powershell -ExecutionPolicy Bypass -File .\demo.ps1 crash
powershell -ExecutionPolicy Bypass -File .\demo.ps1 manual
powershell -ExecutionPolicy Bypass -File .\demo.ps1 status <tripId>
```
Скрипт сам включает нужный сбой, создаёт заказ, раз в секунду печатает статусы шагов и в конце показывает таймлайн. Сценарий `crash` сам роняет и поднимает контейнер оркестратора.

**Особенности Windows**
- В Windows PowerShell 5.1 `curl` — это псевдоним `Invoke-WebRequest`, поэтому curl-команды ниже там не работают. Используйте `demo.ps1`, Swagger или `curl.exe` (с экранированием кавычек это неудобно).
- Postgres проброшен на порт **5433** (а не 5432), потому что на Windows 5432 часто занят локально установленным Postgres. Для DBeaver/pgAdmin: `localhost:5433`, пользователь, пароль и база `trip`.
- Если порт 8000 или 8001 занят: `netstat -ano | findstr :8000`, затем завершить процесс или поменять порт в `docker-compose.yml`.
- Без Docker:
  ```powershell
  cd orchestrator
  python -m venv .venv
  .venv\Scripts\Activate.ps1
  pip install -r requirements.txt
  $env:DATABASE_URL = "postgresql://trip:trip@localhost:5433/trip"
  uvicorn app.main:app --port 8000
  ```
  Имитатор запускается так же в папке `suppliers`: `uvicorn main:app --port 8001`.
- `.gitattributes` фиксирует окончания строк (LF для SQL и Dockerfile), чтобы git на Windows не превратил их в CRLF.

## API (кратко)

| Метод | Путь | Что делает |
|---|---|---|
| POST | `/api/v1/trips` | Создать заказ. Заголовок `Idempotency-Key` обязателен. `202` новый, `200` повтор (`duplicate: true`), `409` тот же ключ с другим телом, `400` нет ключа |
| GET | `/api/v1/trips/{id}` | Статус заказа и шагов |
| GET | `/api/v1/trips/{id}/events` | Таймлайн событий |
| GET | `/api/v1/trips` | Список заказов |
| POST | `/api/v1/trips/{id}/cancel` | Отмена клиентом (компенсация) |
| POST | `/api/v1/trips/{id}/retry-compensation` | Ручной разбор: заказ в `FAILED` снова на компенсацию (когда поставщик ожил). `409`, если статус не `FAILED` |
| POST | `/api/v1/demo/faults` | Включить сбой: `{"supplier":"HOTEL","mode":"reject","count":1}` |
| GET | `/api/v1/demo/supplier-reservations` | Сколько броней реально создано у поставщиков |
| POST | `/api/v1/demo/reset-faults` | Выключить все сбои |

Статусы заказа: `NEW`, `IN_PROGRESS`, `CONFIRMED`, `COMPENSATING`, `CANCELLED`, `FAILED` (компенсация не удалась, нужен ручной разбор).
Статусы позиции: `PENDING`, `BOOKING`, `UNKNOWN`, `CONFIRMED`, `FAILED`, `CANCELLING`, `CANCELLED`. Типы позиций строчными: `flight`, `hotel`, `insurance`, `transfer`.
Таймлайн (`/events`) строится из журнала `saga_steps`: действия `book`, `check`, `cancel` и их результат.
Режимы сбоев (`count: -1` = до выключения): `reject`, `timeout`, `error500`, `ambiguous`, `slow`, `cancel_error`.

## Как работает (для защиты)

1. `POST /trips` в одной транзакции создаёт заказ и шаги. Уникальный индекс на `idempotency_key` не даст создать дубль даже при двух одновременных запросах.
2. Воркер берёт заказ через `SELECT … FOR UPDATE SKIP LOCKED` и «арендует» его (`locked_until`), поэтому два воркера не обработают один заказ.
3. Перед вызовом поставщика позиция сохраняется как `BOOKING`, а в `saga_steps` пишется запись с `request_id`. Сначала запись в БД, потом вызов.
4. Таймаут или `202` не считаются отказом: шаг `UNKNOWN`, затем уточнение статуса по `request_id` с экспоненциальной задержкой. Повторный `reserve` идёт с тем же `request_id`, и поставщик не создаёт вторую бронь.
5. Бизнес-отказ гостиницы: пробуем запасную (`alternativeHotelIds`). Нет замены: заказ `COMPENSATING`, подтверждённые шаги отменяются в обратном порядке, итог `CANCELLED`.
6. Компенсация не удалась после N попыток: `FAILED`, нужен ручной разбор. Когда поставщик снова доступен, `POST /trips/{id}/retry-compensation` обнуляет счётчики попыток отмены, и воркер доводит отмену до `CANCELLED` (отмена у поставщика идемпотентна).
7. После рестарта воркер просто продолжает цикл: незавершённые заказы есть в БД, позиции `BOOKING` и `UNKNOWN` уточняются у поставщика.

## Сценарии показа

На Windows проще запускать `demo.ps1` (см. раздел «Windows»). Ниже те же шаги через curl для Linux, macOS и Git Bash.

Удобно задать переменные:
```bash
API=localhost:8000/api/v1
H='Content-Type: application/json'
```

**1. Успешный заказ**
```bash
curl -s -X POST $API/trips -H "$H" -H 'Idempotency-Key: demo-success-1' -d @examples/trip.json
curl -s $API/trips/<tripId>            # шаги по очереди становятся CONFIRMED
```

**2. Отказ гостиницы и компенсация**
```bash
curl -s -X POST $API/demo/faults -H "$H" -d '{"supplier":"HOTEL","mode":"reject","count":-1}'
curl -s -X POST $API/trips -H "$H" -H 'Idempotency-Key: demo-reject-1' -d @examples/trip-no-alternative.json
curl -s $API/trips/<tripId>/events     # flight book CONFIRMED -> hotel book REJECTED -> flight cancel CANCELLED -> CANCELLED
curl -s -X POST $API/demo/reset-faults
```
Вариант с заменой: `count: 1` и `examples/trip.json` (есть `H-102`). Итог `CONFIRMED`, в шаге гостиницы `note: замена`.

**3. Повторный запрос не создаёт второй заказ**
```bash
curl -s -X POST $API/trips -H "$H" -H 'Idempotency-Key: demo-success-1' -d @examples/trip.json
# -> 200, тот же tripId, "duplicate": true
curl -s $API/trips                                 # заказ один
curl -s $API/demo/supplier-reservations            # брони не задвоились
```

**4. Таймаут поставщика (бонус)**
```bash
curl -s -X POST $API/demo/faults -H "$H" -d '{"supplier":"INSURANCE","mode":"timeout","count":1}'
curl -s -X POST $API/trips -H "$H" -H 'Idempotency-Key: demo-timeout-1' -d @examples/trip.json
# в событиях: INSURANCE UNKNOWN (timeout) -> уточнили статус -> CONFIRMED; страховка забронирована один раз
```

**5. Рестарт посреди процесса**
```bash
curl -s -X POST $API/demo/faults -H "$H" -d '{"supplier":"TRANSFER","mode":"slow","count":1}'
curl -s -X POST $API/trips -H "$H" -H 'Idempotency-Key: demo-crash-1' -d @examples/trip.json
docker compose kill orchestrator       # пока идут шаги
docker compose start orchestrator
curl -s $API/trips/<tripId>            # продолжил с того же шага -> CONFIRMED
```
Паузу между шагами задаёт `STEP_DELAY` в `docker-compose.yml` (сейчас 2 с). Для показа можно поставить 3–4.
Имитатор поставщиков во время показа не перезапускаем: его состояние хранится в памяти.

## Что проверено

- Схема и запросы воркера прогнаны на PostgreSQL 16: повторная вставка с тем же ключом ничего не создаёт, второй воркер не берёт арендованный заказ, перезапущенный воркер с тем же `WORKER_ID` забирает свой заказ сразу.
- Логика саги прогнана на подставной БД и подставном поставщике по сценариям: успех; отказ гостиницы с заменой и без замены; таймаут; неоднозначный ответ; 500; рестарт до и после отправки запроса; отмена клиентом; неудачная компенсация; недоступный поставщик.
- `orchestrator/tests/saga_smoke.py`: настоящий `saga.py` против настоящего имитатора по HTTP (БД в памяти), 10 сценариев. Запуск: поднять имитатор на 8001, затем `cd orchestrator; python tests/saga_smoke.py`.
- Полный запуск в Docker (Docker Desktop на Windows 11, PostgreSQL 16) проверен: все сценарии `demo.ps1` (success, reject, alternative, duplicate, timeout, crash) дают ожидаемый итог.

## Что согласовать с командой

- **Фронт:** поля и статусы из таблицы API; фронт генерирует `Idempotency-Key` (UUID) один раз на нажатие «Заказать» и повторяет его при ретрае; опрос `GET /trips/{id}` раз в 1 с.
- **Инфраструктура:** переменные окружения из `docker-compose.yml`. Внутри Docker адреса сервисов указываются по именам (`http://suppliers:8001`), а не через `localhost`. Нужен стабильный `WORKER_ID`.
- **БД:** схема в `schema.sql`. Оркестратору нужны в том числе: детали и запасные варианты позиции, `request_id` (для замены гостиницы новый), `request_hash`, аренда заказа (`locked_by`, `locked_until`), `next_attempt_at`, `cancel_requested`. Удалять или переименовывать их нельзя без правки `orchestrator/app`.
- **Тестирование:** сценарии из раздела «Сценарии показа» как приёмочные тесты.
