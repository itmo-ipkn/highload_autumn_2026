INSERT INTO default.events
WITH rand(1) % 100 AS bucket,
     multiIf(bucket < 55, 'view', bucket < 80, 'click', bucket < 90, 'add_to_cart', bucket < 98, 'purchase', 'refund') AS kind
SELECT toDateTime('2025-01-01 00:00:00', 'UTC') + toIntervalSecond(rand(2) % (90 * 86400)),
       kind, 1 + rand(3) % 100000,
       ['RU','DE','CN','US','BR','IN'][1 + rand(4) % 6],
       if(kind IN ('view', 'click'), 0, toDecimal64(1 + 1000 * pow(rand(5) / 4294967295, 3), 2))
FROM numbers(10000000);
