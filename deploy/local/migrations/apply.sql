SELECT pg_advisory_xact_lock(6442026);
CREATE TABLE IF NOT EXISTS schema_versions (id integer PRIMARY KEY);
SELECT EXISTS (SELECT 1 FROM schema_versions WHERE id = 1) AS applied
\gset
\if :applied
\else
    \ir 001.sql
    INSERT INTO schema_versions VALUES (1);
\endif
