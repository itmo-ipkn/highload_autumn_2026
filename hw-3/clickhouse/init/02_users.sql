CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
SETTINGS readonly = 1,
         max_memory_usage = 2000000000,
         max_execution_time = 30;

CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY '67fdcd1f31ac25fdbfd0f0446e36a9fb323617585b6a027350ba1b1b73e9a635'
SETTINGS PROFILE analyst_profile;

GRANT SELECT ON default.events TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_quota
FOR INTERVAL 1 HOUR MAX queries = 100
TO analyst_ro;
