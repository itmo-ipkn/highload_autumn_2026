-- analyst_ro: только SELECT из events, ограничения в профиле, квота 100 запросов в час.
-- Пароль лежит в .env (ANALYST_PASSWORD), здесь только SHA-256 от пароля с солью.
-- Сменили пароль - пересчитайте хеш:
--   printf '%s%s' "$ANALYST_PASSWORD" 81ba560437fab9b599cf31d6efe4221f | sha256sum
-- Пароль default задаётся в .env (CLICKHOUSE_PASSWORD), для CREATE USER ему нужен
-- CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 (см. compose.yaml).

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_ro_profile
SETTINGS
    readonly = 1,
    max_memory_usage = 2000000000,
    max_execution_time = 30;

CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY 'e3bcf68dae762a1d835b69b96e9b9fec2bd7595b7495497c7e5c21665b6cb3e3'
    SALT '81ba560437fab9b599cf31d6efe4221f'
    SETTINGS PROFILE 'analyst_ro_profile';

CREATE QUOTA IF NOT EXISTS analyst_ro_quota
    FOR INTERVAL 1 hour MAX queries = 100
    TO analyst_ro;

GRANT SELECT ON default.events TO analyst_ro;
