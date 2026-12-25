CREATE SETTINGS PROFILE analyst_ro_profile SETTINGS
    readonly = 1,
    max_memory_usage = 2000000000,
    max_execution_time = 30;

CREATE USER analyst_ro
    IDENTIFIED WITH sha256_hash BY 'ee24de8207189fa4c7f251212f06e8e44080043952b92c568215b831705b7359'
    SETTINGS PROFILE 'analyst_ro_profile';

GRANT SELECT ON default.events TO analyst_ro;

CREATE QUOTA analyst_ro_quota
    FOR INTERVAL 1 hour MAX queries = 100
    TO analyst_ro;
