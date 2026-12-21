-- The dashboard only observes: it reads data and statistics and cannot write anywhere.
CREATE ROLE dashboard LOGIN PASSWORD 'dashboard' IN ROLE pg_read_all_data, pg_monitor;
GRANT CONNECT ON DATABASE person_db, registry_db, legacy_db TO dashboard;
