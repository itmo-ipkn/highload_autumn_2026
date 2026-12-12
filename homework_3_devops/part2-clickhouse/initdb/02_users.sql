-- 02_users.sql — read-only аналитик с лимитами и квотой.
--
-- sha256_hash: в файле лежит не пароль, а его sha256. Пароль — analyst_ro_2026.
-- Получить хеш: python3 -c "import hashlib;print(hashlib.sha256(b'analyst_ro_2026').hexdigest())"
--
-- readonly=1 — запрет на любые изменения данных и схемы (это не про GRANT, а про режим сессии).
-- max_memory_usage=2 ГБ — лимит памяти НА ЗАПРОС; без него один тяжёлый JOIN может съесть всю RAM.
-- max_execution_time=30 — прибивает запрос, который не уложился в 30 секунд.
-- Квота — ограничение на количество запросов за интервал, а не на их ресурсы.

CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY 'cb179f3010b489d4f91f0ee89ca26b169b4553222cb7774e74e6123c67234fb3'
    SETTINGS readonly = 1,
             max_memory_usage = 2000000000,
             max_execution_time = 30;

-- только чтение и только по своей базе
GRANT SELECT ON analytics.* TO analyst_ro;

-- не более 100 запросов в час: защита от случайного цикла в чужом скрипте
CREATE QUOTA IF NOT EXISTS analyst_hourly
    FOR INTERVAL 1 hour MAX queries = 100
    TO analyst_ro;
