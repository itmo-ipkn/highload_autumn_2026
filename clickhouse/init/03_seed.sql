INSERT INTO events
SELECT
    toDateTime(now() - age) AS event_time,
    multiIf(r < 60, 'view',
            r < 85, 'click',
            r < 95, 'add_to_cart',
            r < 99, 'purchase',
            'refund') AS event_type,
    uid AS user_id,
    ['RU','DE','FR','US','BR','IN','CN','JP','ES','IT'][cid] AS country,
    if(event_type IN ('view','click'),
       CAST(0 AS Decimal(12, 2)),
       CAST(randLogNormal(3.4, 0.8) AS Decimal(12, 2))) AS amount
FROM
(
    SELECT
        rand() % 100      AS r,      -- 0..99: какой это тип
        rand() % 7776000  AS age,    -- 0..90 дней назад, в секундах
        rand() % 100000 + 1 AS uid,  -- 1..100000
        rand64() % 10 + 1 AS cid     -- 1..10: индекс страны (rand64: младшие биты rand() коррелируют)
    FROM numbers(10000000)
);