"""
External Hive table lifecycle with plain Spark SQL:
create external table -> insert a row -> select -> drop table -> clean up data -> drop database
(the database is only dropped if this script created it).

Works unchanged on:
  * Spark 2 (CDP 7.1.9)  -> submit with `spark-submit`
  * Spark 3 (CDP 7.1.9)  -> submit with `spark3-submit`

No HWC needed: external tables are not ACID, so Spark reads/writes the files directly.
Usage:  spark[3]-submit 01_external_table_demo.py [db_name] [table_name] [hdfs_location]
"""
import sys
from pyspark.sql import SparkSession

DB = sys.argv[1] if len(sys.argv) > 1 else "demo_db"
TABLE = sys.argv[2] if len(sys.argv) > 2 else "ext_demo"
# Default external warehouse dir on CDP; change if your cluster differs.
LOCATION = (sys.argv[3] if len(sys.argv) > 3
            else "/warehouse/tablespace/external/hive/{}.db/{}".format(DB, TABLE))
FQ_TABLE = "{}.{}".format(DB, TABLE)


def delete_hdfs_path(spark, path):
    """DROP TABLE on an EXTERNAL table leaves the files behind, so remove them explicitly."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(hconf)
    if fs.exists(hpath):
        fs.delete(hpath, True)
        print("Deleted data directory: {}".format(path))


spark = (SparkSession.builder
         .appName("external-table-demo")
         .enableHiveSupport()
         .getOrCreate())
print("Spark version: {}".format(spark.version))

# Remember whether the database already existed, so we never drop one we didn't create.
db_existed = DB in [d.name for d in spark.catalog.listDatabases()]

try:
    spark.sql("CREATE DATABASE IF NOT EXISTS {}".format(DB))

    # 1. Create the external table
    spark.sql("DROP TABLE IF EXISTS {}".format(FQ_TABLE))
    spark.sql("""
        CREATE EXTERNAL TABLE {tbl} (
            id   INT,
            name STRING
        )
        STORED AS PARQUET
        LOCATION '{loc}'
    """.format(tbl=FQ_TABLE, loc=LOCATION))
    print("Created external table {} at {}".format(FQ_TABLE, LOCATION))

    # 2. Insert a row
    spark.sql("INSERT INTO {} VALUES (1, 'alice')".format(FQ_TABLE))

    # 3. Select the data
    spark.sql("SELECT * FROM {}".format(FQ_TABLE)).show()

    # Confirm the table type
    spark.sql("DESCRIBE FORMATTED {}".format(FQ_TABLE)) \
         .filter("col_name IN ('Type', 'Location')").show(truncate=False)

finally:
    # 4. Drop the table (metadata only for EXTERNAL) and remove the files
    spark.sql("DROP TABLE IF EXISTS {}".format(FQ_TABLE))
    delete_hdfs_path(spark, LOCATION)
    print("Dropped {}".format(FQ_TABLE))

    # 5. Drop the database, but only if we created it. No CASCADE: if something else
    #    put tables in it, the drop fails and the database is left alone.
    if db_existed:
        print("Database {} already existed before this run, leaving it in place".format(DB))
    else:
        try:
            spark.sql("DROP DATABASE IF EXISTS {}".format(DB))
            print("Dropped database {}".format(DB))
        except Exception as e:
            print("Could not drop database {}: {}".format(DB, e))
    spark.stop()
