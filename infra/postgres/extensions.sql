-- PostgreSQL extensions (design v3.0, Review 2). Run as the superuser by the one-shot `postgres-extensions`
-- container on every `docker compose up` (idempotent), and by the tests (smarthire_common.testing).
-- An extension needs a superuser to install; the service users can't do it themselves.
--
-- TimescaleDB for Analytics only: installed into its OWN schema, `timescaledb`, and only analytics_user may
-- use it. Other services' schemas don't see it. Analytics' migrations call it qualified, e.g.
-- timescaledb.create_hypertable(...). The library is loaded at server start (shared_preload_libraries).
CREATE SCHEMA IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS timescaledb WITH SCHEMA timescaledb;
GRANT USAGE ON SCHEMA timescaledb TO analytics_user;
