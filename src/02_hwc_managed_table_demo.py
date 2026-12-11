"""
Hive managed (ACID) table lifecycle through the Hive Warehouse Connector (HWC):
create managed table -> insert (SQL and DataFrame write) -> select -> drop.

Works on:
  * Spark 2 (CDP 7.1.9)  -> jar/zip from /opt/cloudera/parcels/CDH/lib/hive_warehouse_connector/
  * Spark 3 (CDP 7.1.9)  -> jar/zip from /opt/cloudera/parcels/SPARK3/lib/spark3/hwc_for_spark3/
The Python API (pyspark_llap) is the same; only the jar/zip and submit command differ.
See README.md for the submit commands and required --conf settings.

Usage: spark[3]-submit [HWC options] 02_hwc_managed_table_demo.py [db_name] [table_name]
"""
import sys
from pyspark.sql import SparkSession
from pyspark_llap import HiveWarehouseSession

DB = sys.argv[1] if len(sys.argv) > 1 else "demo_db"
TABLE = sys.argv[2] if len(sys.argv) > 2 else "hwc_managed_demo"
FQ_TABLE = "{}.{}".format(DB, TABLE)

spark = (SparkSession.builder
         .appName("hwc-managed-table-demo")
         .enableHiveSupport()
         .getOrCreate())
print("Spark version: {}".format(spark.version))

hwc = HiveWarehouseSession.session(spark).build()

try:
    hwc.executeUpdate("CREATE DATABASE IF NOT EXISTS {}".format(DB))
    hwc.dropTable(FQ_TABLE, True, True)          # ifExists=True, purge=True

    # 1. Create a managed (transactional/ACID ORC) table.
    #    Option A: builder API
    (hwc.createTable(FQ_TABLE)
        .ifNotExists()
        .column("id", "int")
        .column("name", "string")
        .create())
    #    Option B: plain DDL through HiveServer2
    #    hwc.executeUpdate("CREATE TABLE {} (id INT, name STRING) STORED AS ORC "
    #                      "TBLPROPERTIES ('transactional'='true')".format(FQ_TABLE))
    print("Created managed table {}".format(FQ_TABLE))

    # 2a. Insert a row with SQL (executed in Hive via HiveServer2)
    hwc.executeUpdate("INSERT INTO {} VALUES (1, 'alice')".format(FQ_TABLE))

    # 2b. Insert rows from a Spark DataFrame via the HWC data source
    df = spark.createDataFrame([(2, "bob")], ["id", "name"])
    (df.write
       .format(HiveWarehouseSession().HIVE_WAREHOUSE_CONNECTOR)
       .option("table", FQ_TABLE)
       .mode("append")
       .save())

    # 3. Select the data
    print("--- read via hwc.sql() (returns a Spark DataFrame) ---")
    hwc.sql("SELECT * FROM {} ORDER BY id".format(FQ_TABLE)).show()

    print("--- read via hwc.executeQuery() (always goes through HS2/LLAP) ---")
    hwc.executeQuery("SELECT COUNT(*) AS cnt FROM {}".format(FQ_TABLE)).show()

finally:
    # 4. Drop the table. For a managed table this also removes the data.
    hwc.dropTable(FQ_TABLE, True, True)
    print("Dropped {}".format(FQ_TABLE))
    hwc.close()
    spark.stop()
