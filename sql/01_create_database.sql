-- ============================================================
-- sql/01_create_database.sql
-- Creates the nyc_taxi database and sets up the foundation.
-- Run this ONCE before creating any tables.
-- ============================================================

-- Create the database
CREATE DATABASE IF NOT EXISTS nyc_taxi;

-- Verify creation
SHOW DATABASES LIKE 'nyc_taxi';
