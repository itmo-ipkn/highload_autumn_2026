CREATE PROFILE IF NOT EXISTS analyst_ro_profile
SETTINGS readonly = 1, max_memory_usage = 2147483648, max_execution_time = 30;

CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY '10025c2356d6e427d6204a68732e8c4f0881d982eabb0f0fac3e43e592d068a3'
SETTINGS PROFILE analyst_ro_profile;

GRANT SELECT ON default.events TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_ro_quota
FOR INTERVAL 1 HOUR MAX QUERIES = 100
TO analyst_ro;
