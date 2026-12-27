# Databricks notebook source
# MAGIC %md
# MAGIC ## Session 1 · shared setup
# MAGIC This notebook is pulled into the demo with `%run ./includes/setup`.
# MAGIC Everything defined here (variables, functions) becomes available in the calling notebook.
# MAGIC
# MAGIC **Change names in one place:** edit the three values below. If you change `CATALOG` or `SCHEMA`,
# MAGIC also use Find & Replace (Ctrl+Shift+H in the notebook) on `fdh_dbx_genai_poc.session1` in the demo notebook.

# COMMAND ----------

CATALOG = "fdh_dbx_genai_poc"   # a catalog you can create, or an existing sandbox catalog you can use
SCHEMA = "session1"
VOLUME = "raw_files"

# Optional: a cloud path covered by a Unity Catalog EXTERNAL LOCATION you can write to,
# e.g. "abfss://container@account.dfs.core.windows.net/fdh_dbx_genai_poc/orders_ext"
# Leave empty if you have no external location: the demo will skip the external-table cells.
EXTERNAL_PATH = ""

VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
ORDERS_TABLE = f"{CATALOG}.{SCHEMA}.orders"

# Small sample used if the UI upload fails during the live demo
ORDERS_CSV = """order_id,customer,product,category,quantity,unit_price,order_date
1001,Dua,ThinkPad X1,Laptops,5,1450.00,2026-12-20
1002,Dua,USB-C Dock,Accessories,2,189.00,2026-12-05
1003,Jeta,USB-C Dock,Accessories,4,189.00,2026-12-07
1004,Dua,MacBook Air,Laptops,4,1299.00,2026-12-06
1005,Dua,Keychron K8,Accessories,5,109.00,2026-12-07
1006,Arta,MacBook Air,Laptops,4,1299.00,2026-12-08
1007,Blerim,ThinkPad X1,Laptops,4,1450.00,2026-12-11
1008,Dua,USB-C Dock,Accessories,2,189.00,2026-12-17
1009,Fatos,MX Master 3S,Accessories,5,99.00,2026-12-08
1010,Jeta,USB-C Dock,Accessories,2,189.00,2026-12-07
1011,Fatos,ThinkPad X1,Laptops,3,1450.00,2026-12-03
1012,Kushtrim,MX Master 3S,Accessories,3,99.00,2026-12-24
1013,Lena,ThinkPad X1,Laptops,4,1450.00,2026-12-06
1014,Gresa,MacBook Air,Laptops,1,1299.00,2026-12-02
1015,Jeta,LG 27UL850,Monitors,3,399.00,2026-12-06
1016,Fatos,LG 27UL850,Monitors,4,399.00,2026-12-17
1017,Dua,USB-C Dock,Accessories,2,189.00,2026-12-06
1018,Lena,Dell U2724D,Monitors,2,489.00,2026-12-24
1019,Kushtrim,USB-C Dock,Accessories,4,189.00,2026-12-01
1020,Elira,MacBook Air,Laptops,1,1299.00,2026-12-11
"""


def list_files(path):
    """Show the files in a folder as a table (uses dbutils.fs)."""
    files = dbutils.fs.ls(path)
    display(spark.createDataFrame([(f.name, f.size) for f in files], "name STRING, size_bytes LONG"))


print(f"Setup loaded  ->  catalog: {CATALOG} | schema: {SCHEMA} | volume path: {VOLUME_PATH}")
print("External path:", EXTERNAL_PATH or "(not set, external-table cells will be skipped)")
