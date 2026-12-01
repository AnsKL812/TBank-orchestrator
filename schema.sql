-- PostgreSQL 13+ (gen_random_uuid встроен)

CREATE TABLE orders (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    client_id        TEXT NOT NULL,
    idempotency_key  TEXT NOT NULL UNIQUE,         -- защита от повторного заказа
    request_hash     TEXT,                         -- sha256 тела запроса: тот же ключ с другим телом -> 409
    customer         JSONB NOT NULL DEFAULT '{}'::jsonb,  -- имя и email клиента; client_id = email
    status           TEXT NOT NULL DEFAULT 'NEW'
        CHECK (status IN ('NEW','IN_PROGRESS','CONFIRMED','COMPENSATING','CANCELLED','FAILED')),
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,     -- клиент попросил отмену -> компенсация
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(), -- когда воркер возьмёт заказ снова
    locked_by        TEXT,                         -- аренда: какой воркер держит заказ
    locked_until     TIMESTAMPTZ,                  -- ... и до какого времени
    version          INTEGER NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE order_items (
    id                    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id              UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    type                  TEXT NOT NULL CHECK (type IN ('flight','hotel','insurance','transfer')),
    status                TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING','BOOKING','CONFIRMED','FAILED','UNKNOWN','CANCELLING','CANCELLED')),
    details               JSONB NOT NULL DEFAULT '{}'::jsonb,  -- что бронировать (рейс, даты, hotelId...)
    alternatives          JSONB NOT NULL DEFAULT '[]'::jsonb,  -- запасные гостиницы
    request_id            TEXT NOT NULL UNIQUE,    -- текущий идемпотентный id запроса к поставщику
    provider_ref          TEXT,
    attempt_count         INTEGER NOT NULL DEFAULT 0,
    check_count           INTEGER NOT NULL DEFAULT 0,  -- сколько раз подряд уточняли статус
    compensation_attempts INTEGER NOT NULL DEFAULT 0,  -- сколько раз пытались отменить
    last_error            TEXT,
    note                  TEXT,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (order_id, type)                        -- одна позиция каждого типа в заказе
);

CREATE TABLE saga_steps (                          -- журнал действий: аудит и восстановление
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id   UUID   NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    item_id    BIGINT NOT NULL REFERENCES order_items(id) ON DELETE CASCADE,
    action     TEXT NOT NULL CHECK (action IN ('book','check','cancel')),
    request_id TEXT NOT NULL,
    outcome    TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Быстрый поиск «зависших» заказов для recover()
CREATE INDEX idx_orders_active ON orders(status) WHERE status IN ('IN_PROGRESS','COMPENSATING');
-- Под запрос воркера «дай следующий заказ, который пора обрабатывать»
CREATE INDEX idx_orders_ready  ON orders(next_attempt_at)
    WHERE status IN ('NEW','IN_PROGRESS','COMPENSATING','CONFIRMED');
CREATE INDEX idx_items_order   ON order_items(order_id);
CREATE INDEX idx_steps_order   ON saga_steps(order_id);

-- updated_at и version обновляются автоматически
CREATE FUNCTION orders_touch() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := now();
    NEW.version    := OLD.version + 1;
    RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE TRIGGER trg_orders_touch BEFORE UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION orders_touch();

-- Описание для документации (\d+ и инструменты вроде DBeaver покажут комментарии)
COMMENT ON TABLE  orders      IS 'Заказ составной поездки; один заказ = одна сага';
COMMENT ON COLUMN orders.idempotency_key IS 'Ключ от клиента: повторный запрос с тем же ключом не создаёт второй заказ';
COMMENT ON COLUMN orders.request_hash IS 'sha256 тела запроса: тот же ключ с другим телом -> 409';
COMMENT ON COLUMN orders.cancel_requested IS 'Клиент попросил отменить заказ: воркер запустит компенсацию';
COMMENT ON COLUMN orders.next_attempt_at IS 'Когда воркер возьмёт заказ снова (паузы между шагами, backoff)';
COMMENT ON COLUMN orders.locked_by IS 'Воркер, который обрабатывает заказ (аренда до locked_until); два воркера не возьмут один заказ';
COMMENT ON COLUMN orders.version IS 'Растёт при каждом UPDATE (триггер); для оптимистичных блокировок';
COMMENT ON TABLE  order_items IS 'Позиции заказа: flight, hotel, insurance, transfer; у каждой свой статус';
COMMENT ON COLUMN order_items.details IS 'Параметры брони для поставщика; без них после рестарта неясно, что бронировать';
COMMENT ON COLUMN order_items.alternatives IS 'Запасные гостиницы на случай отказа, пробуются по порядку';
COMMENT ON COLUMN order_items.request_id IS 'Идемпотентный id запроса к поставщику: order_id:type, для замены гостиницы order_id:hotel:<hotelId>';
COMMENT ON COLUMN order_items.provider_ref IS 'Идентификатор брони у поставщика (нужен для отмены)';
COMMENT ON COLUMN order_items.status IS 'UNKNOWN = таймаут или неоднозначный ответ, нужна проверка статуса у поставщика';
COMMENT ON TABLE  saga_steps  IS 'Журнал обращений к поставщикам: book, check, cancel';
COMMENT ON COLUMN saga_steps.request_id IS 'Идемпотентный идентификатор запроса к поставщику (order_id:type)';
