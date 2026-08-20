-- ============================================================
-- sql/08_users_and_roles.sql
-- Multi-User Access Control — ClickHouse RBAC
-- ============================================================
--
-- ClickHouse supports two user management systems:
--   1. XML-based (users.xml) — declarative, version-controlled (used in config/)
--   2. SQL-based (CREATE USER) — dynamic, runtime management
--
-- We use SQL-based here because:
--   - Changes take effect immediately without restarting ClickHouse
--   - Standard SQL syntax familiar from other databases
--   - Roles can be GRANTED/REVOKED without redeploying config
--
-- RBAC Concepts:
--   ROLE:       A named set of privileges (like a group)
--   USER:       An identity that can log in and hold roles
--   GRANT:      Assign a privilege to a role/user
--   REVOKE:     Remove a privilege
--   ROW POLICY: Filter rows a user can see (row-level security)
-- ============================================================

-- Run these as the 'default' admin user


-- ============================================================
-- STEP 1: Create Roles
-- Roles are reusable privilege bundles.
-- Assign roles to users rather than granting directly to users —
-- this is the standard RBAC pattern.
-- ============================================================

-- Analyst role: full read access to nyc_taxi
CREATE ROLE IF NOT EXISTS analyst_role;
GRANT SELECT ON nyc_taxi.* TO analyst_role;
-- Also grant access to system tables for monitoring
GRANT SELECT ON system.parts TO analyst_role;
GRANT SELECT ON system.columns TO analyst_role;
GRANT SELECT ON system.tables TO analyst_role;
GRANT SELECT ON system.processes TO analyst_role;

-- Ingestor role: write access to raw table only
CREATE ROLE IF NOT EXISTS ingestor_role;
GRANT INSERT ON nyc_taxi.yellow_trips_raw TO ingestor_role;

-- Pipeline role: read+write for automation scripts
CREATE ROLE IF NOT EXISTS pipeline_role;
GRANT SELECT, INSERT ON nyc_taxi.* TO pipeline_role;
GRANT SELECT ON system.parts TO pipeline_role;


-- ============================================================
-- STEP 2: Create Users
-- ============================================================

-- Read-only analyst (BI team / dashboard user)
CREATE USER IF NOT EXISTS analyst
    IDENTIFIED WITH sha256_password BY 'analyst_pass_2025'
    DEFAULT ROLE analyst_role
    SETTINGS
        max_memory_usage = 5000000000,          -- 5 GB max
        max_execution_time = 120,               -- 2 min query timeout
        max_result_rows = 100000;               -- Prevent huge result sets

-- Write-only ingestor (pipeline service account)
CREATE USER IF NOT EXISTS ingestor
    IDENTIFIED WITH sha256_password BY 'ingest_pass_2025'
    DEFAULT ROLE ingestor_role
    SETTINGS
        max_memory_usage = 8000000000;          -- 8 GB for bulk inserts

-- Pipeline automation user (read + write)
CREATE USER IF NOT EXISTS pipeline_user
    IDENTIFIED WITH sha256_password BY 'pipeline_pass_2025'
    DEFAULT ROLE pipeline_role;


-- ============================================================
-- STEP 3: Grant Roles to Users
-- ============================================================
GRANT analyst_role TO analyst;
GRANT ingestor_role TO ingestor;
GRANT pipeline_role TO pipeline_user;


-- ============================================================
-- STEP 4: Verify Permissions
-- ============================================================

-- Show all users
SHOW USERS;

-- Show grants for analyst
SHOW GRANTS FOR analyst;

-- Show grants for ingestor
SHOW GRANTS FOR ingestor;

-- List all roles
SHOW ROLES;

-- Check current user's grants (run as each user to verify)
SHOW GRANTS FOR CURRENT_USER();


-- ============================================================
-- STEP 5: ROW LEVEL SECURITY (Advanced)
-- Simulate a multi-tenant scenario:
-- Suppose "vendor 1" data should only be visible to vendor1_user.
-- ============================================================

CREATE USER IF NOT EXISTS vendor1_analyst
    IDENTIFIED WITH sha256_password BY 'vendor1_pass_2025';

-- Row policy: vendor1_analyst can only see rows where vendor_id = '1'
CREATE ROW POLICY IF NOT EXISTS vendor1_filter
    ON nyc_taxi.yellow_trips_raw
    FOR SELECT
    USING vendor_id = '1'
    TO vendor1_analyst;

-- Also grant SELECT on the table (row policy restricts WHICH rows)
GRANT SELECT ON nyc_taxi.yellow_trips_raw TO vendor1_analyst;

-- Verify: When logged in as vendor1_analyst:
-- SELECT DISTINCT vendor_id FROM nyc_taxi.yellow_trips_raw;
-- → Should ONLY return '1', even though table has '2' as well


-- ============================================================
-- CLEANUP (run to reset if needed)
-- ============================================================
-- DROP USER IF EXISTS analyst, ingestor, pipeline_user, vendor1_analyst;
-- DROP ROLE IF EXISTS analyst_role, ingestor_role, pipeline_role;
-- DROP ROW POLICY IF EXISTS vendor1_filter ON nyc_taxi.yellow_trips_raw;
