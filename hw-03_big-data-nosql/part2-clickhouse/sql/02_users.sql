CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY '796abb02dd143c6c6bf746ebbff37b664dd162c0086f8ce93a5a5c4edab5dbc4';

GRANT SELECT ON default.events TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
    SETTINGS readonly = 1,
             max_memory_usage = 2147483648,
             max_execution_time = 30
    TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_quota
    FOR INTERVAL 1 hour MAX queries = 100
    TO analyst_ro;