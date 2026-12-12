CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY '2719cc66dc3cfcf629a5a1dbe5340fbba8d6f4dd4fd71cb60805467fb40bc62e';

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_limits
    SETTINGS readonly = 1, max_memory_usage = 2147483648, max_execution_time = 30
    TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_hourly
    FOR INTERVAL 1 HOUR MAX queries = 100
    TO analyst_ro;

GRANT SELECT ON default.events TO analyst_ro;
