-- Read-only analyst: hashed password, settings profile and an hourly quota.
-- Password: analyst_pass_2026  ->  sha256 below (echo -n 'analyst_pass_2026' | sha256sum)

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_ro_profile SETTINGS
    readonly = 1,                    -- only SELECT/SHOW/DESCRIBE, settings cannot be changed
    max_memory_usage = 2147483648,   -- 2 GiB per query
    max_execution_time = 30;         -- seconds

CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY '7e7bad38e61753495cd26dfbcb7e2b78e0df8a2664cc8366139933bfccaed86f'
    SETTINGS PROFILE 'analyst_ro_profile';

GRANT SELECT ON default.events TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_ro_quota
    FOR INTERVAL 1 hour MAX queries = 100
    TO analyst_ro;
