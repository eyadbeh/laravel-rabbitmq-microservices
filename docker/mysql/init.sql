-- Each service owns its database; the _test databases are for running the suites on MySQL.
CREATE DATABASE IF NOT EXISTS order_service;
CREATE DATABASE IF NOT EXISTS order_service_test;
CREATE DATABASE IF NOT EXISTS inventory_service;
CREATE DATABASE IF NOT EXISTS inventory_service_test;

GRANT ALL PRIVILEGES ON order_service.* TO 'demo'@'%';
GRANT ALL PRIVILEGES ON order_service_test.* TO 'demo'@'%';
GRANT ALL PRIVILEGES ON inventory_service.* TO 'demo'@'%';
GRANT ALL PRIVILEGES ON inventory_service_test.* TO 'demo'@'%';
