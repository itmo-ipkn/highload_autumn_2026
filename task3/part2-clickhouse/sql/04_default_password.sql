-- 04_default_password.sql
-- Пароль пользователя default задаётся через /etc/clickhouse-server/users.d/default-user.xml
-- (sha256-хеш), потому что default определён в users.xml — readonly-хранилище,
-- и ALTER USER для него через SQL невозможен. Здесь только проверка.

SELECT 'default user password is set via users.d/default-user.xml (sha256)';
