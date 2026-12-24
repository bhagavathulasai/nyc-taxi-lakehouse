-- Databricks notebook source
-- 00_setup: create the schemas and volumes. Safe to run more than once.
-- First check the catalog name. This project expects a catalog called "workspace".
SHOW CATALOGS;

-- COMMAND ----------

-- One schema per medallion layer.
CREATE SCHEMA IF NOT EXISTS workspace.bronze COMMENT 'Raw data, exactly as received';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.silver COMMENT 'Cleaned data';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.gold COMMENT 'Star schema for analysis';

-- COMMAND ----------

-- Volume for the files uploaded by hand.
CREATE VOLUME IF NOT EXISTS workspace.bronze.landing COMMENT 'Uploaded source files';

-- COMMAND ----------

-- Volume where Auto Loader remembers which files it has already loaded.
-- It is separate from landing so that source files and pipeline state never mix.
CREATE VOLUME IF NOT EXISTS workspace.bronze.checkpoints COMMENT 'Auto Loader checkpoints';

-- COMMAND ----------

-- Expect two volumes: checkpoints and landing.
SHOW VOLUMES IN workspace.bronze;
