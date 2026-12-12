CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY 'c556e011d6e05af26872dc74a77e010d5a1dea8f7339f6944be5d0d38cb8749a';

GRANT SELECT ON default.events TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_readonly
SETTINGS readonly = 1 CONST,
         max_memory_usage = 2147483648 MAX 2147483648,
         max_execution_time = 30 MAX 30
TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_hourly
FOR INTERVAL 1 HOUR MAX queries = 100
TO analyst_ro;
