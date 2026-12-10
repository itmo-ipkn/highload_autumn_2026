CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY '5cadfc0b2630a6e421b74bd0b92f4218df78ad93b33d7b95007a144e448cc359';

GRANT SELECT ON netinventory.events TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS warehouse_readonly SETTINGS
    readonly = 1 READONLY,
    max_memory_usage = 2147483648 READONLY,
    max_execution_time = 30 READONLY
TO analyst_ro;

CREATE QUOTA IF NOT EXISTS warehouse_hourly
KEYED BY user_name
FOR INTERVAL 1 HOUR MAX queries = 100
TO analyst_ro;
