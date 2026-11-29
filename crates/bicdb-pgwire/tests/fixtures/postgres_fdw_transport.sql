-- Apply as the fixture login to a disposable loopback PostgreSQL 18 instance.
-- Its hostssl pg_hba.conf entry must use scram-sha-256.
-- Provide the certificate hostname and its CA PEM to the integration test.
CREATE SCHEMA "Foreign fixture";
CREATE TABLE "Foreign fixture"."Rows" (
    "Quoted""id" int4,
    label text,
    active bool,
    negative_zero float8
);
INSERT INTO "Foreign fixture"."Rows" VALUES
    (1, 'é', true, '-0'::float8),
    (2, NULL, false, NULL);
CREATE VIEW "Foreign fixture"."Oversized" AS SELECT repeat('x', 65537) AS label;
CREATE VIEW "Foreign fixture"."Too many rows" AS
    SELECT ''::text AS label FROM generate_series(1, 4097);
CREATE VIEW "Foreign fixture"."Wrong type" AS SELECT 1 AS label WHERE false;
CREATE VIEW "Foreign fixture"."Slow" AS SELECT ''::text AS label FROM pg_sleep(9);
