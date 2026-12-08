CREATE SETTINGS PROFILE IF NOT EXISTS analyst_ro_readonly
    SETTINGS readonly = 1, max_memory_usage = 2147483648, max_execution_time = 30;

CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY '__ANALYST_HASH__'
    SETTINGS PROFILE analyst_ro_readonly;

CREATE QUOTA IF NOT EXISTS analyst_ro_quota
    FOR INTERVAL 1 HOUR MAX queries = 100
    TO analyst_ro;