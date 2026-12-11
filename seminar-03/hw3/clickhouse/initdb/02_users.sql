-- 02_users.sql — analyst_ro: read-only user with memory / time / quota limits.
--
-- ClickHouse stores the password as its SHA-256 hash (system.users.auth_type =
-- sha256_password). The hex below is sha256('hw3_analyst_ro_2026'), so the
-- client still authenticates with the password itself.

CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY 'd979be399d9bea7d3a4421ea45e8a3a0f825404762d6cbfe75f0826ba33946fe'
    HOST ANY
    DEFAULT DATABASE hw3
    SETTINGS
        readonly = 1,
        max_memory_usage = 2000000000,   -- 2 GB
        max_execution_time = 30,          -- seconds
        max_result_rows = 10000;

-- Quota: no more than 100 queries per hour.
-- ClickHouse 24.3 allows only one restriction per quota, so the memory /
-- execution-time limits are attached to the user as settings (above) and the
-- query-rate limit is a separate quota object.
CREATE QUOTA IF NOT EXISTS analyst_ro_hourly
    FOR INTERVAL 1 hour
    MAX queries = 100
    TO analyst_ro;

GRANT SELECT ON hw3.events TO analyst_ro;
