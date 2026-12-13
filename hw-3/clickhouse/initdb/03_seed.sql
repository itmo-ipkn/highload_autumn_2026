-- 10 000 000 событий за 2026-09-01 .. 2026-11-30 (91 день).
-- Одинаковые вызовы rand() в одном запросе вычисляются один раз, поэтому у каждого
-- свой аргумент: rand(1), rand(2)... Тип выбирается во внутреннем запросе, amount
-- считается уже от выбранного типа.
--   типы: view 55 %, click 25 %, add_to_cart 10 %, purchase 7 %, refund 3 %
--   user_id: 1..100000, плотность к малым id выше (квадрат равномерного)
--   amount: логнормальное, медиана ~40; у view и click - 0
INSERT INTO default.events (event_time, event_type, user_id, country, amount)
SELECT
    toDateTime('2026-09-01 00:00:00') + toIntervalSecond(rand(1) % (91 * 86400)) AS event_time,
    multiIf(t < 0.55, 'view', t < 0.80, 'click', t < 0.90, 'add_to_cart', t < 0.97, 'purchase', 'refund') AS event_type,
    1 + toUInt64(floor(pow(u, 2) * 100000)) AS user_id,
    multiIf(c < 0.40, 'RU', c < 0.55, 'KZ', c < 0.65, 'BY', c < 0.75, 'UZ', c < 0.83, 'AM', c < 0.90, 'GE', c < 0.96, 'RS', 'DE') AS country,
    -- через целые копейки: прямой перевод Float в Decimal отбрасывает, а не округляет
    if(event_type IN ('view', 'click'), toDecimal64(0, 2), toDecimal64(round(randLogNormal(3.7, 0.9) * 100), 2) / 100) AS amount
FROM
(
    SELECT
        rand(2) / 4294967296. AS t,
        rand(3) / 4294967296. AS u,
        rand(4) / 4294967296. AS c
    FROM numbers(10000000)
);
