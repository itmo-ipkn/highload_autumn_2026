CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY '9a60a2b7545edb1fd772b0beae1e2fbd3e759ef58569b969298b02dfe9cb9d7d';

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
SETTINGS
    readonly = 1 CONST,
    max_memory_usage = 2147483648 CONST,
    max_execution_time = 30 CONST
TO analyst_ro;

GRANT SELECT ON default.events TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_quota
KEYED BY user_name
FOR INTERVAL 1 HOUR MAX queries = 100
TO analyst_ro;