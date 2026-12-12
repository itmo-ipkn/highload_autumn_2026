-- 01_schema.sql — схема таблицы событий.
--
-- MergeTree: данные лежат отсортированными по ORDER BY, разреженный первичный индекс
-- (одна запись на 8192 строки) позволяет отсекать гранулы, а не читать файл целиком.
--
-- PARTITION BY toYYYYMM(event_time): три месяца данных = три партиции. Запрос «за октябрь»
-- не читает сентябрь и ноябрь, а удаление месяца — это DROP PARTITION, а не перезапись.
-- Партиционировать по дню здесь нельзя: 90 партиций × вставки = тысячи parts и merge pressure.
--
-- ORDER BY (event_type, event_time): тип события первым, потому что все три запроса задания
-- так или иначе фильтруют по типу (топ-10 purchase, квантили по purchase); внутри типа
-- данные упорядочены по времени, что даёт отсечение по диапазону дат и лучшее сжатие.

CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.events
(
    event_time  DateTime,
    event_type  LowCardinality(String),
    user_id     UInt64,
    country     LowCardinality(String),
    amount      Decimal(12, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, event_time);
