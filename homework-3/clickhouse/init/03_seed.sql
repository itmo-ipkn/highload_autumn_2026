INSERT INTO events
SELECT
    toDateTime('2026-09-01 00:00:00') + rand(1) % (91 * 86400) AS event_time,
    multiIf(type_rand < 60, 'view', type_rand < 85, 'click', type_rand < 94, 'add_to_cart', type_rand < 99, 'purchase', 'refund') AS event_type,
    rand(3) % 100000 + 1 AS user_id,
    multiIf(country_rand < 45, 'RU', country_rand < 65, 'KZ', country_rand < 80, 'BY', country_rand < 92, 'DE', 'US') AS country,
    if(event_type IN ('view', 'click'), 0, randLogNormal(3, 1)) AS amount
FROM
(
    SELECT
        number,
        rand(2) % 100 AS type_rand,
        rand(4) % 100 AS country_rand
    FROM numbers(10000000)
);
