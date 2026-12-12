CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY '5498b41e90f913bca0b394b69ebadd8d00db0a1df7ba8655bbbdd9fef6429dbd';

GRANT SELECT ON default.events TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
    SETTINGS readonly = 1, max_memory_usage = 2147483648, max_execution_time = 30
    TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_quota
    KEYED BY user_name
    FOR INTERVAL 1 HOUR MAX queries = 100
    TO analyst_ro;
