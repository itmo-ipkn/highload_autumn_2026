-- Профиль настроек: только чтение, не больше 2 ГБ памяти и 30 секунд на запрос.
CREATE SETTINGS PROFILE IF NOT EXISTS analyst_ro_profile
    SETTINGS readonly = 1,
             max_memory_usage = 2147483648,
             max_execution_time = 30;

-- Пароль хранится как sha256-хеш (сам пароль — в README):
--   printf '%s' '<пароль>' | shasum -a 256
CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY '046dfb643e21766ebe6b1d1eae737d7f57d265cba0cc290edc6aa144da76d454'
    DEFAULT DATABASE default
    SETTINGS PROFILE 'analyst_ro_profile';

GRANT SELECT ON default.events TO analyst_ro;

-- Не больше 100 запросов в час.
CREATE QUOTA IF NOT EXISTS analyst_ro_quota
    FOR INTERVAL 1 hour MAX queries = 100
    TO analyst_ro;
