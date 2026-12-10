-- Партиции по месяцам: 3 партиции на 3 месяца, старые месяцы удаляются DROP PARTITION.
-- Ключ сортировки: сначала event_type (5 значений) - запросы по одному типу (топ по purchase)
-- читают только его диапазон гранул; затем user_id - агрегация по пользователю идёт по
-- порядку ключа; event_time - диапазоны времени внутри пользователя.
CREATE TABLE IF NOT EXISTS default.events
(
    event_time DateTime,
    event_type LowCardinality(String),
    user_id    UInt64,
    country    LowCardinality(String),
    amount     Decimal(12, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, user_id, event_time);
