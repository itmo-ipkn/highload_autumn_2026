FROM clickhouse/clickhouse-server:26.11

COPY sql/*.sql /docker-entrypoint-initdb.d
COPY queries/*.sql /queries/

COPY scripts/02_users.sh /docker-entrypoint-initdb.d/02_users.sh
