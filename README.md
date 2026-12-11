# Spark on CDP 7.1.9: external table and HWC managed table examples

| Script | What it does | Needs HWC? |
|---|---|---|
| `src/01_external_table_demo.py` | create external table, insert, select, drop (+ delete files) | No |
| `src/02_hwc_managed_table_demo.py` | create managed ACID table, insert (SQL + DataFrame), select, drop | Yes |

Each script runs on both Spark 2 and Spark 3. The Python code is identical; only the submit
command and HWC jar/zip paths differ.

## Which command is which Spark?
On 7.1.9 the unversioned `spark-submit` points to Spark 2 when the Spark 2 service is present.
Spark 3 comes from the CDS parcel and is invoked with `spark3-submit`. Verify with
`spark-submit --version` and `spark3-submit --version`.

## 1. External table

```bash
# Spark 2
spark-submit  --master yarn --deploy-mode client src/01_external_table_demo.py demo_db ext_demo

# Spark 3
spark3-submit --master yarn --deploy-mode client src/01_external_table_demo.py demo_db ext_demo
```
Kerberized cluster: `kinit <user>` first. Your user needs write access to the external
warehouse path (a Ranger HDFS/Hive policy).

## 2. HWC managed table

Find your exact versions first:
```bash
ls /opt/cloudera/parcels/CDH/lib/hive_warehouse_connector/                 # Spark 2
ls /opt/cloudera/parcels/SPARK3/lib/spark3/hwc_for_spark3/                 # Spark 3
```

### Spark 2
```bash
HWC_DIR=/opt/cloudera/parcels/CDH/lib/hive_warehouse_connector
spark-submit --master yarn --deploy-mode client \
  --jars     $HWC_DIR/hive-warehouse-connector-assembly-<version>.jar \
  --py-files $HWC_DIR/pyspark_hwc-<version>.zip \
  --conf spark.sql.hive.hiveserver2.jdbc.url="jdbc:hive2://<zk1>:2181,<zk2>:2181,<zk3>:2181/;serviceDiscoveryMode=zooKeeper;zooKeeperNamespace=hiveserver2" \
  --conf spark.datasource.hive.warehouse.read.mode=JDBC_CLUSTER \
  --conf spark.datasource.hive.warehouse.load.staging.dir=/tmp/staging/hwc \
  --conf spark.sql.hive.hiveserver2.jdbc.url.principal='hive/_HOST@<REALM>' \
  --conf spark.security.credentials.hiveserver2.enabled=false \
  --conf spark.kryo.registrator=com.qubole.spark.hiveacid.util.HiveAcidKyroRegistrator \
  --conf spark.sql.extensions=com.hortonworks.spark.sql.rule.Extensions \
  src/02_hwc_managed_table_demo.py demo_db hwc_managed_demo
```

### Spark 3
```bash
HWC_DIR=/opt/cloudera/parcels/SPARK3/lib/spark3/hwc_for_spark3
spark3-submit --master yarn --deploy-mode client \
  --jars     $HWC_DIR/hive-warehouse-connector-spark3-assembly-<version>.jar \
  --py-files $HWC_DIR/pyspark_hwc-spark3-<version>.zip \
  ...same --conf options as Spark 2... \
  src/02_hwc_managed_table_demo.py demo_db hwc_managed_demo
```

### Shortcut if your admin already configured HWC in Cloudera Manager
The docs describe `spark.cloudera.useHWC=true`, which puts the HWC jars on the classpath and applies
the HWC settings configured in Cloudera Manager, so you only add the flag:
```bash
spark-submit  --conf spark.cloudera.useHWC=true --py-files <pyspark_hwc zip> ... src/02_hwc_managed_table_demo.py
spark3-submit --conf spark.cloudera.useHWC=true --py-files <pyspark_hwc-spark3 zip> ... src/02_hwc_managed_table_demo.py
```

### Notes
* `--deploy-mode cluster`: set `spark.security.credentials.hiveserver2.enabled=true` instead of `false`.
* Read modes: `JDBC_CLUSTER` is simplest. `DIRECT_READER_V2` reads ACID tables directly
  (no HS2), but only for reads, and writes still need HWC. `SECURE_ACCESS` is for Ranger
  column masking/row filtering with staging, and needs `load.staging.dir`.
* The HWC jar/zip must be passed with `--jars`/`--py-files` (or via `useHWC`), otherwise
  `import pyspark_llap` fails.
* Your user needs Ranger Hive policies for the database and table (create/insert/drop).

## References (docs.cloudera.com)
* HWC getting started (7.1.9): https://docs.cloudera.com/cdp-private-cloud-base/7.1.9/integrating-hive-and-bi/topics/hive-hwc-getting-started.html
* Migrating Spark applications (Spark 2 to 3 on 7.1.9): https://docs.cloudera.com/cdp-private-cloud-base/7.1.9/cds-3/topics/spark-application-migration.html
