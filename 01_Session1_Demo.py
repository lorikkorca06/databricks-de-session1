# Databricks notebook source
# MAGIC %md
# MAGIC # Session 1 · Live demo
# MAGIC **Foundations, Platform & Delta Lake**, Databricks Data Engineer track · 28.12.2026
# MAGIC
# MAGIC | Step | What we do |
# MAGIC |---|---|
# MAGIC | 1 | Workspace tour, compute (done in the UI) |
# MAGIC | 2 | Notebook basics: `%run`, `%python`, `%sql`, `%md`, `dbutils`, `display()` |
# MAGIC | 3 | Git folder (done in the UI; this notebook lives in one) |
# MAGIC | 4 | Catalog, schema, Volume, upload a file |
# MAGIC | 5 | Create a managed Delta table |
# MAGIC | 6 | Change it: insert, update |
# MAGIC | 7 | History, time travel, RESTORE |
# MAGIC | 8 | DROP: managed vs external, UNDROP |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Notebook basics
# MAGIC `%run` executes another notebook **inline**: its variables and functions become available here.

# COMMAND ----------

# MAGIC %run ./includes/setup

# COMMAND ----------

# The default language of this notebook is Python, so no magic command is needed.
# CATALOG and VOLUME_PATH come from the %run above.
print("Catalog from setup notebook:", CATALOG)
print("Spark version:", spark.version)

# COMMAND ----------

# display() renders a DataFrame as an interactive table (and can switch to a chart)
display(spark.range(1, 6).withColumnRenamed("id", "number"))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- %sql switches this one cell to SQL
# MAGIC SELECT current_user() AS me, current_catalog() AS catalog_in_use, current_date() AS today

# COMMAND ----------

# dbutils = Databricks utilities: fs (files), widgets (parameters), secrets, notebook
dbutils.help()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Unity Catalog objects: catalog → schema → volume
# MAGIC If you cannot create a catalog, use an existing one you have access to: change `CATALOG` in `includes/setup`
# MAGIC and Find & Replace `fdh_dbx_genai_poc` in this notebook.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- CREATE CATALOG IF NOT EXISTS fdh_dbx_genai_poc;
# MAGIC CREATE SCHEMA IF NOT EXISTS fdh_dbx_genai_poc.session1;
# MAGIC CREATE VOLUME IF NOT EXISTS fdh_dbx_genai_poc.session1.raw_files
# MAGIC   COMMENT 'Landing area for Session 1 files';

# COMMAND ----------

# MAGIC %md
# MAGIC **Upload in the UI:** Catalog → `fdh_dbx_genai_poc` → `session1` → Volumes → `raw_files` → **Upload to this volume** → `orders.csv`
# MAGIC
# MAGIC *Fallback if the upload is slow or blocked: run the next cell. It writes the same file with `dbutils.fs.put`.*

# COMMAND ----------

# FALLBACK ONLY: writes orders.csv into the Volume
dbutils.fs.put(f"{VOLUME_PATH}/orders.csv", ORDERS_CSV, overwrite=True)

# COMMAND ----------

# dbutils.fs works with Volume paths: /Volumes/<catalog>/<schema>/<volume>/...
list_files(VOLUME_PATH)

# COMMAND ----------

# Peek at the raw file (no table yet: these are just files governed by Unity Catalog)
display(spark.read.option("header", True).csv(f"{VOLUME_PATH}/orders.csv"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Create a managed Delta table
# MAGIC No `LOCATION` clause → **managed** table. Delta is the default format, so `USING DELTA` is optional.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS fdh_dbx_genai_poc.session1.orders (
# MAGIC   order_id    INT,
# MAGIC   customer    STRING,
# MAGIC   product     STRING,
# MAGIC   category    STRING,
# MAGIC   quantity    INT,
# MAGIC   unit_price  DECIMAL(10,2),
# MAGIC   order_date  DATE
# MAGIC )
# MAGIC COMMENT 'Session 1 demo: orders';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Load the file from the Volume into the table (loading methods in depth: Session 2)
# MAGIC INSERT INTO fdh_dbx_genai_poc.session1.orders
# MAGIC SELECT CAST(order_id AS INT), customer, product, category,
# MAGIC        CAST(quantity AS INT), CAST(unit_price AS DECIMAL(10,2)), CAST(order_date AS DATE)
# MAGIC FROM read_files('/Volumes/fdh_dbx_genai_poc/session1/raw_files/orders.csv',
# MAGIC                 format => 'csv', header => true);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM fdh_dbx_genai_poc.session1.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Look for: Type = MANAGED, Provider = delta, Location = storage Unity Catalog manages
# MAGIC DESCRIBE EXTENDED fdh_dbx_genai_poc.session1.orders

# COMMAND ----------

# Schema enforcement: appending a column the table does not have is rejected
from pyspark.sql.functions import lit
try:
    (spark.table(ORDERS_TABLE).limit(1)
          .withColumn("discount", lit(0.1))
          .write.mode("append").saveAsTable(ORDERS_TABLE))
except Exception as e:
    print("Write rejected:", str(e).splitlines()[0][:300])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Change the table
# MAGIC Every write becomes a new **version** in the transaction log.

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO fdh_dbx_genai_poc.session1.orders VALUES
# MAGIC   (1021, 'Ilir', 'Dell U2724D', 'Monitors', 2, 489.00, DATE'2026-12-28');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- A correct change: laptop prices go up 10%
# MAGIC UPDATE fdh_dbx_genai_poc.session1.orders
# MAGIC SET unit_price = unit_price * 1.10
# MAGIC WHERE category = 'Laptops';

# COMMAND ----------

# Remember the last good version (used by the Python fallback for RESTORE)
good_version = spark.sql(f"DESCRIBE HISTORY {ORDERS_TABLE} LIMIT 1").first()["version"]
print("Last good version:", good_version)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The mistake: an UPDATE without a WHERE clause
# MAGIC UPDATE fdh_dbx_genai_poc.session1.orders
# MAGIC SET unit_price = 0;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM fdh_dbx_genai_poc.session1.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · History, time travel, RESTORE

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY fdh_dbx_genai_poc.session1.orders

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Read an older version: the table itself does not change
# MAGIC SELECT * FROM fdh_dbx_genai_poc.session1.orders VERSION AS OF 3 ORDER BY order_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Same thing with the @v shortcut, comparing versions side by side
# MAGIC SELECT 'now' AS version, SUM(quantity * unit_price) AS revenue FROM fdh_dbx_genai_poc.session1.orders
# MAGIC UNION ALL
# MAGIC SELECT 'v3', SUM(quantity * unit_price) FROM fdh_dbx_genai_poc.session1.orders@v3

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Undo the mistake. Use the version just before the bad UPDATE in DESCRIBE HISTORY (normally 3).
# MAGIC RESTORE TABLE fdh_dbx_genai_poc.session1.orders TO VERSION AS OF 3;

# COMMAND ----------

# FALLBACK ONLY: use this instead if the version numbers differ from 3
# spark.sql(f"RESTORE TABLE {ORDERS_TABLE} TO VERSION AS OF {good_version}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- RESTORE is itself a new version: history is never rewritten
# MAGIC DESCRIBE HISTORY fdh_dbx_genai_poc.session1.orders

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM fdh_dbx_genai_poc.session1.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · DROP: managed vs external
# MAGIC ### Managed table

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE fdh_dbx_genai_poc.session1.orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Dropped tables stay recoverable for the recovery period (default 7 days)
# MAGIC SHOW TABLES DROPPED IN fdh_dbx_genai_poc.session1

# COMMAND ----------

# MAGIC %sql
# MAGIC UNDROP TABLE fdh_dbx_genai_poc.session1.orders;
# MAGIC SELECT COUNT(*) AS rows_back FROM fdh_dbx_genai_poc.session1.orders;

# COMMAND ----------

# MAGIC %md
# MAGIC ### External table
# MAGIC Needs an **external location** (storage credential + path) in Unity Catalog. Set `EXTERNAL_PATH` in `includes/setup`.

# COMMAND ----------

if EXTERNAL_PATH:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.orders_ext
        LOCATION '{EXTERNAL_PATH}'
        AS SELECT * FROM {ORDERS_TABLE}
    """)
    display(spark.sql(f"DESCRIBE EXTENDED {CATALOG}.{SCHEMA}.orders_ext").filter("col_name IN ('Type', 'Location', 'Provider')"))
else:
    print("EXTERNAL_PATH not set: explain external tables from slide 15.")

# COMMAND ----------

# The transaction log is visible on an external table's path: one JSON file per commit
if EXTERNAL_PATH:
    list_files(f"{EXTERNAL_PATH}/_delta_log")

# COMMAND ----------

if EXTERNAL_PATH:
    spark.sql(f"DROP TABLE {CATALOG}.{SCHEMA}.orders_ext")
    print("Table dropped from Unity Catalog. Files still in storage:")
    list_files(EXTERNAL_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recap
# MAGIC - `catalog.schema.table`: every object lives in Unity Catalog
# MAGIC - Delta = Parquet files + `_delta_log`. Every write is a version
# MAGIC - `DESCRIBE HISTORY` → `VERSION AS OF` / `@v` → `RESTORE`
# MAGIC - `DROP` on managed: files deleted after the recovery period (UNDROP until then). On external: files stay
