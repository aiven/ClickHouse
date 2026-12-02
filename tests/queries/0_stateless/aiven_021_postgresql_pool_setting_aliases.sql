-- The managed configuration and existing profiles use these earlier names of PostgreSQL pool settings,
-- so they must stay accepted as aliases.

SELECT name, alias_for FROM system.settings
WHERE name IN ('postgresql_connection_pool_max_tries', 'postgresql_connection_pool_connect_timeout')
ORDER BY name;

SET postgresql_connection_pool_max_tries = 5, postgresql_connection_pool_connect_timeout = 6;
SELECT getSetting('postgresql_connection_pool_retries'), getSetting('postgresql_connection_attempt_timeout');

SELECT getSetting('postgresql_connection_pool_retries'), getSetting('postgresql_connection_attempt_timeout')
SETTINGS postgresql_connection_pool_max_tries = 7, postgresql_connection_pool_connect_timeout = 8;
