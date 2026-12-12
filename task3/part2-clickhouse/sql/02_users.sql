-- 02_users.sql: пользователь analyst_ro (readonly), пароли не пустые.
-- Пароль хранится как sha256-хеш (SHA256_PASSWORD: в access-контроле лежит
-- только хеш, пароль в открытом виде не сохраняется).

-- 1) analyst_ro с sha256-паролем
CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_password BY 'analyst_ro_Pass!2026'
    DEFAULT DATABASE hw;

-- Права: только чтение БД hw (отдельный statement, не внутри CREATE USER)
GRANT SELECT ON hw.* TO analyst_ro;

-- Профиль с ограничениями: readonly, 2 GB памяти, 30 сек
CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
    SETTINGS readonly = 1, max_memory_usage = 2147483648, max_execution_time = 30
    TO analyst_ro;

-- Квота: не более 100 запросов в час
CREATE QUOTA IF NOT EXISTS analyst_quota
    FOR INTERVAL 1 HOUR MAX QUERIES 100
    TO analyst_ro;

-- 2) Пароль default изменяем в 04_analyst_password.sql — последним,
--    чтобы не сломать выполнение init-скриптов (они идут от default).
