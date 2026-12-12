CREATE USER IF NOT EXISTS analyst_ro IDENTIFIED WITH sha256_hash BY
    '46f4da722c376c276bbd9b6cbbc7c836a17f88194a95d111f5347b9152f7f606';
GRANT SELECT ON default.events TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_limits
    SETTINGS readonly = 1, max_memory_usage = 2147483648, max_execution_time = 30
    TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_hour
    KEYED BY user_name FOR INTERVAL 1 HOUR MAX queries = 100
    TO analyst_ro;
