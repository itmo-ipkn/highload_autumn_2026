-- The plaintext demo password is documented only for reproducing this local lab.
CREATE USER IF NOT EXISTS analyst_ro IDENTIFIED WITH sha256_hash BY
    '0e88aca26ab084fb7c31df12ef6a78cb86516adf151169a7a3a641e3ea8c2a54';

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_limits
SETTINGS readonly = 1,
    max_memory_usage = 2000000000 CONST,
    max_execution_time = 30 CONST
TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_hourly
FOR INTERVAL 1 HOUR MAX queries = 100 TO analyst_ro;

GRANT SELECT ON hw3.events TO analyst_ro;
