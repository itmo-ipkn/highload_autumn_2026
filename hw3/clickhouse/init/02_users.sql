-- SHA-256 of the demo analyst password documented in README.MD.
CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY '16a474b8cb696a0882527d2c165babeaef637b9c9f8cf15f8a24881903873c42';
GRANT SELECT ON default.events TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
    SETTINGS readonly = 1 READONLY,
             max_memory_usage = 2000000000 READONLY,
             max_execution_time = 30 READONLY
    TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_per_hour
    KEYED BY user_name
    FOR INTERVAL 1 HOUR MAX queries = 100
    TO analyst_ro;
