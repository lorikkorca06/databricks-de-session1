# Databricks notebook source
# MAGIC %md
# MAGIC # Reset Session 1 demo
# MAGIC Run after your dry run so the live demo starts clean. Drops the schema (tables + volume) but keeps the catalog.

# COMMAND ----------

# MAGIC %run ./includes/setup

# COMMAND ----------

spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCHEMA} CASCADE")
if EXTERNAL_PATH:
    dbutils.fs.rm(EXTERNAL_PATH, recurse=True)   # external table files are NOT removed by DROP TABLE
print("Reset done. Catalog kept:", CATALOG)
