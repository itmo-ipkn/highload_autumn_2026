-- 03_seed.sql — 10 000 000 rows over three calendar months (Sep, Oct, Nov 2026).
--
-- One INSERT per month, so each INSERT creates its own part inside its own
-- partition and `system.parts` shows three partitions, which is what the task
-- asks to demonstrate.
--
-- Every column is derived from an independent hash of `number`
-- (cityHash64(number, k)), so the distribution is pseudo-random but reproducible:
-- rerunning the seed produces exactly the same data. A single random value per row
-- would correlate the columns, so each column uses its own hash.
--
-- Distribution rules:
--   event_type : view 65%, click 15%, add_to_cart 8%, purchase 7%, refund 5%
--   country    : RU 40%, DE 20%, US 15%, KZ 10%, BY 8%, CN 7%
--   hour of day: 60% of the rows fall in the peak hours 10:00-17:59, 40% in the
--                other 16 hours -> hourly counts are clearly uneven (~3x)
--   amount     : 0 for view/click; a multiplicative long tail for the other types
--                (base per type * exp(u), u in [0, 2))
--   user_id    : 1 .. 100000
SET max_execution_time = 0;

-- September 2026: rows 1 .. 3333333
INSERT INTO hw3.events (event_id, user_id, event_type, country, event_time, amount)
SELECT
    number + 1 AS event_id,
    1 + (number % 100000) AS user_id,
    t AS event_type,
    c AS country,
    toDateTime(toUnixTimestamp('2026-09-01 00:00:00') + (d * 86400 + hr * 3600 + mi * 60 + se)) AS event_time,
    CAST(CASE WHEN t IN ('view', 'click') THEN 0
              WHEN t = 'add_to_cart' THEN round(15 * exp(u / 50.0), 2)
              WHEN t = 'purchase' THEN round(40 * exp(u / 40.0), 2)
              ELSE round(25 * exp(u / 60.0), 2) END AS Decimal(12, 2)) AS amount
FROM
(
    SELECT
        number,
        CASE WHEN cityHash64(number, 1) % 100 < 65 THEN 'view'
             WHEN cityHash64(number, 1) % 100 < 80 THEN 'click'
             WHEN cityHash64(number, 1) % 100 < 88 THEN 'add_to_cart'
             WHEN cityHash64(number, 1) % 100 < 95 THEN 'purchase'
             ELSE 'refund' END AS t,
        CASE WHEN cityHash64(number, 2) % 100 < 40 THEN 'RU'
             WHEN cityHash64(number, 2) % 100 < 60 THEN 'DE'
             WHEN cityHash64(number, 2) % 100 < 75 THEN 'US'
             WHEN cityHash64(number, 2) % 100 < 85 THEN 'KZ'
             WHEN cityHash64(number, 2) % 100 < 93 THEN 'BY'
             ELSE 'CN' END AS c,
        cityHash64(number, 3) % 30 AS d,
        CASE WHEN cityHash64(number, 4) % 100 < 60 THEN 10 + cityHash64(number, 5) % 8
             ELSE (18 + cityHash64(number, 6) % 16) % 24 END AS hr,
        cityHash64(number, 7) % 60 AS mi,
        cityHash64(number, 8) % 60 AS se,
        cityHash64(number, 9) % 100 AS u
    FROM numbers(3333333)
);

-- October 2026: rows 3333334 .. 6666666
INSERT INTO hw3.events (event_id, user_id, event_type, country, event_time, amount)
SELECT
    number + 3333334 AS event_id,
    1 + (number % 100000) AS user_id,
    t AS event_type,
    c AS country,
    toDateTime(toUnixTimestamp('2026-10-01 00:00:00') + (d * 86400 + hr * 3600 + mi * 60 + se)) AS event_time,
    CAST(CASE WHEN t IN ('view', 'click') THEN 0
              WHEN t = 'add_to_cart' THEN round(15 * exp(u / 50.0), 2)
              WHEN t = 'purchase' THEN round(40 * exp(u / 40.0), 2)
              ELSE round(25 * exp(u / 60.0), 2) END AS Decimal(12, 2)) AS amount
FROM
(
    SELECT
        number,
        CASE WHEN cityHash64(number, 1) % 100 < 65 THEN 'view'
             WHEN cityHash64(number, 1) % 100 < 80 THEN 'click'
             WHEN cityHash64(number, 1) % 100 < 88 THEN 'add_to_cart'
             WHEN cityHash64(number, 1) % 100 < 95 THEN 'purchase'
             ELSE 'refund' END AS t,
        CASE WHEN cityHash64(number, 2) % 100 < 40 THEN 'RU'
             WHEN cityHash64(number, 2) % 100 < 60 THEN 'DE'
             WHEN cityHash64(number, 2) % 100 < 75 THEN 'US'
             WHEN cityHash64(number, 2) % 100 < 85 THEN 'KZ'
             WHEN cityHash64(number, 2) % 100 < 93 THEN 'BY'
             ELSE 'CN' END AS c,
        cityHash64(number, 3) % 31 AS d,
        CASE WHEN cityHash64(number, 4) % 100 < 60 THEN 10 + cityHash64(number, 5) % 8
             ELSE (18 + cityHash64(number, 6) % 16) % 24 END AS hr,
        cityHash64(number, 7) % 60 AS mi,
        cityHash64(number, 8) % 60 AS se,
        cityHash64(number, 9) % 100 AS u
    FROM numbers(3333333)
);

-- November 2026: rows 6666667 .. 10000000
INSERT INTO hw3.events (event_id, user_id, event_type, country, event_time, amount)
SELECT
    number + 6666667 AS event_id,
    1 + (number % 100000) AS user_id,
    t AS event_type,
    c AS country,
    toDateTime(toUnixTimestamp('2026-11-01 00:00:00') + (d * 86400 + hr * 3600 + mi * 60 + se)) AS event_time,
    CAST(CASE WHEN t IN ('view', 'click') THEN 0
              WHEN t = 'add_to_cart' THEN round(15 * exp(u / 50.0), 2)
              WHEN t = 'purchase' THEN round(40 * exp(u / 40.0), 2)
              ELSE round(25 * exp(u / 60.0), 2) END AS Decimal(12, 2)) AS amount
FROM
(
    SELECT
        number,
        CASE WHEN cityHash64(number, 1) % 100 < 65 THEN 'view'
             WHEN cityHash64(number, 1) % 100 < 80 THEN 'click'
             WHEN cityHash64(number, 1) % 100 < 88 THEN 'add_to_cart'
             WHEN cityHash64(number, 1) % 100 < 95 THEN 'purchase'
             ELSE 'refund' END AS t,
        CASE WHEN cityHash64(number, 2) % 100 < 40 THEN 'RU'
             WHEN cityHash64(number, 2) % 100 < 60 THEN 'DE'
             WHEN cityHash64(number, 2) % 100 < 75 THEN 'US'
             WHEN cityHash64(number, 2) % 100 < 85 THEN 'KZ'
             WHEN cityHash64(number, 2) % 100 < 93 THEN 'BY'
             ELSE 'CN' END AS c,
        cityHash64(number, 3) % 30 AS d,
        CASE WHEN cityHash64(number, 4) % 100 < 60 THEN 10 + cityHash64(number, 5) % 8
             ELSE (18 + cityHash64(number, 6) % 16) % 24 END AS hr,
        cityHash64(number, 7) % 60 AS mi,
        cityHash64(number, 8) % 60 AS se,
        cityHash64(number, 9) % 100 AS u
    FROM numbers(3333334)
);
