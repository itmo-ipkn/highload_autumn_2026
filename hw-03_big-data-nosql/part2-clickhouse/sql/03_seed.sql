INSERT INTO events (event_time, event_type, user_id, country, amount)
SELECT
    toDateTime('2024-01-01 00:00:00') + toUInt32(r_time % 7862400) AS event_time,

    multiIf(r_type < 0.60, 'view',
            r_type < 0.85, 'click',
            r_type < 0.93, 'add_to_cart',
            r_type < 0.98, 'purchase',
            'refund') AS event_type,

    toUInt64(1 + r_user % 100000) AS user_id,

    multiIf(r_country < 0.30, 'US',
            r_country < 0.45, 'IN',
            r_country < 0.57, 'DE',
            r_country < 0.67, 'GB',
            r_country < 0.77, 'BR',
            r_country < 0.85, 'FR',
            r_country < 0.93, 'JP',
            'FI') AS country,

    if(r_type < 0.85,
       toDecimal64(0, 2),
       CAST(round(r_amount, 2) AS Decimal(12, 2))) AS amount

FROM (
    SELECT
        rand(1) AS r_time,
        rand(2) / 4294967295 AS r_type,
        rand(3) AS r_user,
        rand(4) / 4294967295 AS r_country,
        randLogNormal(3, 0.8) AS r_amount
    FROM numbers(10000000)
);