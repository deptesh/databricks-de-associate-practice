-- Replace main.practice with a catalog.schema where you have the required privileges.

-- 1) Create or replace an empty Delta table (DDL)
CREATE OR REPLACE TABLE main.practice.claims (
  claim_id STRING,
  policy_id STRING,
  claim_amount DECIMAL(12,2),
  claim_date DATE
) USING DELTA;

-- 2) Append rows (DML)
INSERT INTO main.practice.claims
VALUES ('C900', 'P900', 1250.00, DATE '2026-03-01');

-- 3) Update / delete rows (DML)
UPDATE main.practice.claims
SET claim_amount = 1400.00
WHERE claim_id = 'C900';

DELETE FROM main.practice.claims
WHERE claim_id = 'C999';

-- 4) Upsert with MERGE
MERGE INTO main.practice.claims AS t
USING main.practice.claim_updates AS s
ON t.claim_id = s.claim_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- 5) Delta history and time travel
DESCRIBE HISTORY main.practice.claims;
SELECT * FROM main.practice.claims VERSION AS OF 0;

-- 6) File ingestion with COPY INTO
COPY INTO main.practice.bronze_events
FROM '/Volumes/main/practice/landing/events'
FILEFORMAT = JSON
COPY_OPTIONS ('mergeSchema' = 'true');

-- 7) Unity Catalog access: SELECT requires both usage privileges as well.
GRANT USE CATALOG ON CATALOG main TO `analysts`;
GRANT USE SCHEMA ON SCHEMA main.practice TO `analysts`;
GRANT SELECT ON SCHEMA main.practice TO `analysts`;

-- Remove a previously granted privilege:
REVOKE SELECT ON SCHEMA main.practice FROM `analysts`;

-- Inspect grants:
SHOW GRANTS ON SCHEMA main.practice;

-- 8) Liquid Clustering concept (supported tables/runtime required)
-- CREATE TABLE main.practice.claims_clustered (...)
-- USING DELTA
-- CLUSTER BY (policy_id, claim_date);
-- OPTIMIZE main.practice.claims_clustered;

-- 9) Row filter / column mask examples are deliberately omitted from this generic script:
-- they require SQL UDFs, policy/owner privileges, and careful test identities.
-- Review current Unity Catalog docs for exact syntax and workspace prerequisites.
