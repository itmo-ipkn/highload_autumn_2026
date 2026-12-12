-- 02_users.sql — Создание пользователя analyst_ro с ограничениями
CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash
    BY 'f057c76bf30ae0759a780169f1ebdec8e71166fc278bb39b29a46fe3930b8737';

ALTER USER analyst_ro
    SETTINGS
        readonly = 1,
        max_memory_usage = 2147483648,
        max_execution_time = 30;

CREATE QUOTA IF NOT EXISTS quota_analyst_ro
    FOR INTERVAL 1 hour MAX queries = 100
    TO analyst_ro;

GRANT SELECT ON default.events TO analyst_ro;
