-- 03_seed.sql — Заполнение таблицы events 10 000 000 строк

INSERT INTO events
SELECT
    toDateTime(toUInt32(now()) - toUInt32(rand(44) % (90 * 24 * 3600))) AS event_time,

    multiIf(
        rand(11) % 100 < 60, 'view',
        rand(11) % 100 < 80, 'click',
        rand(11) % 100 < 88, 'add_to_cart',
        rand(11) % 100 < 96, 'purchase',
        'refund'
    ) AS event_type,

    (rand(22) % 100000) + 1 AS user_id,

    multiIf(
        rand(33) % 10 < 4, 'US',
        rand(33) % 10 < 6, 'DE',
        rand(33) % 10 < 7, 'CN',
        rand(33) % 10 < 8, 'BR',
        rand(33) % 10 < 9, 'IN',
        'GB'
    ) AS country,

    multiIf(
        event_type IN ('view', 'click'), toDecimal64(0, 2),
        toDecimal64(round(exp(8 + 1.0 * randNormal(0, 1)), 2), 2)
    ) AS amount

FROM numbers(10000000);
