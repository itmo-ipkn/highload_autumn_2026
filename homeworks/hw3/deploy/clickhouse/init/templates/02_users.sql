CREATE USER analyst_ro IDENTIFIED WITH sha256_hash BY {analyst_hash:String};
GRANT SELECT ON default.events TO analyst_ro;
CREATE SETTINGS PROFILE analyst_profile SETTINGS
    readonly = 1, max_memory_usage = 2000000000, max_execution_time = 30
TO analyst_ro;
CREATE QUOTA analyst_hourly FOR INTERVAL 1 HOUR MAX queries = 100 TO analyst_ro;
