CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY '1c01e52241af322369b9ffa407f2845a5d0d808a3d5d4797928341a4dbcea640'
DEFAULT DATABASE lab;

GRANT SELECT ON lab.events TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
SETTINGS
    readonly = 1 CONST,
    max_memory_usage = 2000000000 MAX 2000000000,
    max_execution_time = 30 MAX 30
TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_hourly
KEYED BY user_name
FOR INTERVAL 1 HOUR MAX queries = 100
TO analyst_ro;
