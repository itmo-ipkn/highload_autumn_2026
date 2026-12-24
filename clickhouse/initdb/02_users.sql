-- 02_users.sql : read-only analyst with sha256-stored password, limits and quota
-- Password plaintext for the lab: analyst_ro_2026
-- sha256: cb179f3010b489d4f91f0ee89ca26b169b4553222cb7774e74e6123c67234fb3
CREATE PROFILE IF NOT EXISTS analyst_ro_profile
SETTINGS
    readonly = 1,
    max_memory_usage = 2000000000,   -- 2 GB
    max_execution_time = 30;         -- seconds

CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY 'cb179f3010b489d4f91f0ee89ca26b169b4553222cb7774e74e6123c67234fb3'
SETTINGS PROFILE 'analyst_ro_profile';

CREATE QUOTA IF NOT EXISTS analyst_ro_quota
FOR INTERVAL 1 HOUR MAX QUERIES 100
TO analyst_ro;

GRANT SELECT ON analytics.* TO analyst_ro;
