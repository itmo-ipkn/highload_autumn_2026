CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY '03ac674216f3e15c761ee1a5e255f067953623c8b388b4459e13f978d7c846f4';

GRANT SELECT ON default.events TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_readonly
SETTINGS
    readonly = 1,
    max_memory_usage = 2147483648,
    max_execution_time = 30
TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_hourly
KEYED BY user_name
FOR INTERVAL 1 HOUR MAX QUERIES = 100
TO analyst_ro;
