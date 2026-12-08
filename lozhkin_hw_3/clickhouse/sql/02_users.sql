-- Часть 2.3: пользователь analyst_ro
-- sha256 от пароля из .env (ANALYST_PASSWORD="Analyst2026!ro")
-- Проверка: echo -n 'Analyst2026!ro' | sha256sum
DROP USER IF EXISTS analyst_ro;

CREATE USER analyst_ro
    IDENTIFIED WITH sha256_password BY 'Analyst2026!ro'
    SETTINGS
        readonly = 1,
        max_memory_usage = 2147483648,        -- 2 GB
        max_execution_time = 30;

-- Квота: не более 100 запросов в час
DROP QUOTA IF EXISTS quota_analyst_hour;
CREATE QUOTA quota_analyst_hour
    FOR INTERVAL 1 HOUR MAX QUERIES 100
    TO analyst_ro;

GRANT SELECT ON default.events TO analyst_ro;
