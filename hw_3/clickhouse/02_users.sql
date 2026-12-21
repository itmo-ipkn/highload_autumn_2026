CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile SETTINGS readonly=1, max_memory_usage=2147483648, max_execution_time=30;
CREATE USER IF NOT EXISTS analyst_ro IDENTIFIED WITH sha256_hash BY 'f5211fa91851a47473bae639706005e09abc645cfb820b5a7b96691a603b189a' SETTINGS PROFILE 'analyst_profile';
GRANT SELECT ON lab.events TO analyst_ro;
CREATE QUOTA IF NOT EXISTS analyst_quota KEYED BY user_name FOR INTERVAL 1 HOUR MAX queries=100 TO analyst_ro;
