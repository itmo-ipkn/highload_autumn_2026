INSERT INTO default.events
WITH rand(1) % 100 AS r,
     multiIf(r < 55, 'view', r < 80, 'click', r < 92, 'add_to_cart',
             r < 99, 'purchase', 'refund') AS kind
SELECT toDateTime('2026-01-01', 'UTC') + toIntervalSecond(rand(2) % 7776000),
       kind, 1 + rand(3) % 100000,
       ['RU','KZ','AM','BY','UZ'][1 + rand(4) % 5],
       toDecimal64(if(kind IN ('view','click'), 0,
                      1 + 9999 * pow(rand(5) / 4294967296., 4)), 2)
FROM numbers(10000000)
SETTINGS max_threads = 4;
