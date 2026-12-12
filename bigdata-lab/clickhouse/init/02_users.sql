CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
SETTINGS
    readonly = 1,
    max_memory_usage = 2000000000,
    max_execution_time = 30;

CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY 'f44ceb062e35dfeea6ed7f8524d53bb0bff19f553e25cae7ef4850e4185ccbba'
SETTINGS PROFILE 'analyst_profile';

GRANT SELECT ON default.events TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_quota
KEYED BY user_name
FOR INTERVAL 1 HOUR MAX queries = 100
TO analyst_ro;
