INSERT INTO netinventory.events_seed
WITH
    toDate('2026-09-01') + toInt32(rand(number + 1) % 91) AS candidate_day,
    multiIf(
        rand(number + 2) % 100 < 15, toDate('2026-11-23') + toInt32(rand(number + 3) % 5),
        toDayOfWeek(candidate_day) > 5 AND rand(number + 4) % 100 < 80,
        candidate_day - toInt32(toDayOfWeek(candidate_day) - 5),
        candidate_day
    ) AS work_day,
    if(rand(number + 5) % 100 < 87, 8 + rand(number + 6) % 10, rand(number + 7) % 24) AS hour,
    rand(number + 8) % 100 AS event_roll,
    multiIf(event_roll < 55, 'view', event_roll < 79, 'click',
            event_roll < 92, 'add_to_cart', event_roll < 99, 'purchase', 'refund') AS kind,
    rand(number + 9) % 100 AS country_roll,
    multiIf(country_roll < 64, 'RU', country_roll < 78, 'KZ',
            country_roll < 89, 'BY', country_roll < 96, 'AM', 'RS') AS region,
    [850, 6400, 1250, 2100][1 + rand(number + 10) % 4] AS daily_rate,
    toInt64(daily_rate * (1 + rand(number + 11) % 3)
        + if(rand(number + 12) % 50 = 0, 850 + 6400 + 1250 + 2100, 0)) AS rental_price
SELECT
    toDateTime(work_day, 'UTC') + toIntervalSecond(hour * 3600 + rand(number + 13) % 3600),
    kind,
    toUInt64(1 + rand(number + 14) % 100000),
    region,
    toDecimal64(multiIf(kind IN ('view', 'click'), 0, kind = 'refund', -rental_price, rental_price), 2)
FROM numbers(10000000)
SETTINGS max_threads = 2, max_insert_threads = 1;
