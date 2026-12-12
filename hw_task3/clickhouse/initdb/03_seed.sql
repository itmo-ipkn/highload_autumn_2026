-- 10 000 000 synthetic events over 3 months (2026-09-01 .. 2026-11-30, UTC).
--  * time: uniform over days, within a day ~ normal around 14:00 UTC, sigma 5h, wrapped
--    around midnight (daily peak);
--  * user_id 1..100 000, skewed: user_id = 1 + floor(u^2 * 100000) -> small ids are heavy users;
--  * event_type via rand() with uneven weights: view 60%, click 25%, add_to_cart 9%,
--    purchase 4.5%, refund 1.5%;
--  * country: uneven weights;
--  * amount: 0 for view/click, log-normal (exp(Normal(mu, sigma))) for money events,
--    scaled per country (US/DE pay more, UZ/AM less) so the quantiles differ by country.
INSERT INTO default.events (event_time, event_type, user_id, country, amount)
SELECT
    event_time,
    event_type,
    user_id,
    country,
    toDecimal64(least(1000000, multiIf(
        event_type IN ('view', 'click'), 0,
        event_type = 'purchase',         exp(randNormal(4.0, 1.0)),
        event_type = 'add_to_cart',      exp(randNormal(3.6, 0.9)),
        /* refund */                     exp(randNormal(3.7, 0.8))
    ) * multiIf(country IN ('US', 'DE'), 1.8, country = 'GE', 1.3, country IN ('UZ', 'AM'), 0.7, 1.0)), 2) AS amount
FROM
(
    SELECT
        toDateTime('2026-09-01 00:00:00', 'UTC')
            + toIntervalDay(rand(1) % 91)
            + toIntervalSecond(((toInt64(50400 + 18000 * randNormal(0, 1)) % 86400) + 86400) % 86400) AS event_time,
        multiIf(r < 600, 'view', r < 850, 'click', r < 940, 'add_to_cart', r < 985, 'purchase', 'refund') AS event_type,
        least(toUInt64(1 + floor(pow(rand(2) / 4294967296, 2) * 100000)), 100000) AS user_id,
        multiIf(c < 35, 'RU', c < 47, 'KZ', c < 57, 'BY', c < 66, 'DE', c < 75, 'US',
                c < 83, 'TR', c < 89, 'AM', c < 94, 'UZ', c < 98, 'GE', 'RS') AS country,
        rand(3) % 1000 AS r,
        rand(4) % 100 AS c
    FROM numbers(10000000)
);

OPTIMIZE TABLE default.events FINAL;
