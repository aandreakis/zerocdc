CREATE ROLE observer LOGIN PASSWORD 'demo';
ALTER ROLE observer SET default_transaction_read_only = on;
CREATE ROLE publisher LOGIN PASSWORD 'demo';
CREATE TABLE public.orders (
    id BIGINT PRIMARY KEY,
    status TEXT,
    amount BIGINT NOT NULL,
    day DATE
);
INSERT INTO public.orders VALUES
    (-2,'packed',325,DATE '2026-05-01'),
    (7,'pending',1550,DATE '2026-05-02'),
    (42,NULL,900,DATE '2026-05-03');
GRANT SELECT ON public.orders TO observer;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO observer, publisher;
CREATE SCHEMA replica;
CREATE TABLE replica.orders (LIKE public.orders INCLUDING ALL);
CREATE TABLE replica.reporting (LIKE public.orders INCLUDING ALL);
INSERT INTO replica.orders VALUES (999,'orphan',0,NULL);
GRANT USAGE ON SCHEMA replica TO publisher;
GRANT SELECT, INSERT, UPDATE, DELETE ON replica.orders, replica.reporting TO publisher;
