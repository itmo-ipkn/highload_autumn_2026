CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
SETTINGS readonly = 1, max_memory_usage = 2147483648, max_execution_time = 30;

CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY '20249749412d73a3f5799f6f1dcf910e7b4aa3ce4de133b1f8a63c044792a4e9'
SETTINGS PROFILE analyst_profile;

GRANT SELECT ON default.events TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_quota
FOR INTERVAL 1 HOUR MAX queries = 100
TO analyst_ro;
