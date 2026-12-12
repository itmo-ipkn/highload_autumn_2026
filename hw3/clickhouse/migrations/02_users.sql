CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY 'd4a23325af551b897903de12db25230e895a53e2feddd2dee9272e0c049cfb57';

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_readonly
SETTINGS readonly = 1 CONST,
         max_memory_usage = 2147483648 CONST,
         max_execution_time = 30 CONST
TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_hourly
KEYED BY user_name
FOR INTERVAL 1 HOUR MAX queries = 100
TO analyst_ro;

GRANT SELECT ON default.events TO analyst_ro;
