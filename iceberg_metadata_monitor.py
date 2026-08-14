"""
iceberg_metadata_monitor.py

Monitors Apache Iceberg tables (Hive Metastore catalog) by querying Iceberg's
built-in metadata tables ($snapshots, $files, $manifests, $partitions) and
persists the results to Hive tables so you can build a dashboard (Superset,
Tableau, PowerBI, etc.) on top of them.

Table discovery: rather than hand-maintaining a list, the script can scan one
or more Hive databases and auto-detect which tables are actually Iceberg
tables (vs plain Hive/ORC/Parquet tables) by checking the HMS table property
`table_type = ICEBERG`, which Iceberg always sets on tables it registers in
the Hive Metastore. Non-Iceberg tables are skipped automatically.

Nameservice extraction: rather than just flagging files that don't match one
expected nameservice, the script extracts the scheme+authority prefix (e.g.
"hdfs://nameservice1", "viewfs://mycluster") from every file path and reports
ALL distinct prefixes seen per table, with file counts. This surfaces tables
with mixed/legacy prefixes, migrated clusters, or accidental writes against
the wrong nameservice -- even ones you didn't know to look for.

Usage:
    spark-submit \
        --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.hive:hive-jdbc:3.1.3 \
        --conf spark.sql.catalog.hive_catalog=org.apache.iceberg.spark.SparkCatalog \
        --conf spark.sql.catalog.hive_catalog.type=hive \
        iceberg_metadata_monitor.py

    (the hive-jdbc package is only needed when USE_METASTORE_DB_DISCOVERY =
    True, to query the sys database via HiveServer2 -- match the version to
    your cluster's Hive version. If your HS2 requires Kerberos, make sure
    the driver jar/kinit context is available where Spark runs.)

Schedule this via Airflow/cron (e.g. daily) -- each run appends a new
snapshot of stats tagged with run_ts / run_date, so your dashboard can show
trends over time (file count growth, skew drifting, small-file bloat, etc.)
"""

import sys
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import *

# --------------------------------------------------------------------------
# CONFIG -- edit these for your environment
# --------------------------------------------------------------------------

# Name of the Iceberg catalog you registered in Spark, backed by Hive Metastore
ICEBERG_CATALOG = "hive_catalog"

# --- Fast bulk discovery via Hive's `sys` database (Hive 3+) ---
# Since Hive 3 (HIVE-16580), Hive exposes read-only views over the metastore
# backend tables (TBLS, DBS, TABLE_PARAMS, etc.) as the `sys` database,
# queryable through HiveServer2. This gives the same one-query bulk
# discovery as hitting the metastore RDBMS directly, but without needing
# separate DB credentials -- it goes through the same HiveServer2
# endpoint/auth (Kerberos, LDAP, Ranger, etc.) you already use for Hive.
#
# NOTE: `sys` is exposed via HiveServer2's JDBC interface specifically, not
# through Spark's native metastore-thrift catalog integration -- so this
# connects to HS2 directly with the Hive JDBC driver, separately from
# whatever hive_catalog/spark_catalog Spark session you use elsewhere.
HMS_JDBC_URL = "jdbc:hive2://your-hiveserver2-host:10000/default"
HMS_JDBC_DRIVER = "org.apache.hive.jdbc.HiveDriver"
HMS_JDBC_USER = "your_hive_user"
HMS_JDBC_PASSWORD = "CHANGE_ME"  # or blank string if using Kerberos in the URL, e.g.
# HMS_JDBC_URL = "jdbc:hive2://your-hiveserver2-host:10000/default;principal=hive/_HOST@YOUR.REALM"

# Set True to discover via the sys DB / HiveServer2 (fast, recommended for
# 100s-1000s of tables). Set False to fall back to SHOW TBLPROPERTIES per
# table via Spark's own Hive catalog session (slower, but needs no separate
# HS2 connection).
USE_METASTORE_DB_DISCOVERY = True

# Name of the default Hive catalog used purely for metadata introspection
# (SHOW TABLES / SHOW TBLPROPERTIES) -- only used when
# USE_METASTORE_DB_DISCOVERY is False. In almost all setups this is
# "spark_catalog".
HIVE_METASTORE_CATALOG = "spark_catalog"

# --- Table selection ---
# Option A: leave this empty to auto-discover every Iceberg table in
# DATABASES_TO_SCAN. Option B: hardcode specific (db, table) pairs to skip
# discovery entirely and only monitor those.
TABLES_TO_MONITOR = [
    # ("analytics", "orders"),
    # ("analytics", "customers"),
]

# Databases to scan when TABLES_TO_MONITOR is empty. Leave as None to scan
# every database visible in the Hive Metastore (can be slow on large clusters
# since it issues SHOW TBLPROPERTIES per table -- prefer listing specific dbs).
DATABASES_TO_SCAN = ["analytics"]  # e.g. ["analytics", "staging", "raw"]

# Nameservice(s)/prefixes you EXPECT to see, e.g. "nameservice1" or "mycluster".
# Used only to flag unexpected prefixes in the summary (is_expected column) --
# every distinct prefix found is still reported regardless of this list.
EXPECTED_NAMESERVICES = ["nameservice1"]

# Regex to pull the "scheme://authority" prefix off a file path, e.g.
#   hdfs://nameservice1/warehouse/db/table/data/file.parquet -> hdfs://nameservice1
#   viewfs://mycluster/warehouse/...                          -> viewfs://mycluster
#   s3a://bucket-name/warehouse/...                           -> s3a://bucket-name
# Paths with no scheme (relative paths) won't match and are labelled separately.
NAMESERVICE_PREFIX_REGEX = r"^([a-zA-Z][a-zA-Z0-9+.-]*://[^/]+)"

# Hive database/tables where monitoring output is written
MONITOR_DB = "iceberg_monitoring"
SNAPSHOTS_TBL = f"{MONITOR_DB}.snapshot_stats"
FILES_SUMMARY_TBL = f"{MONITOR_DB}.file_stats_summary"
FILES_DETAIL_TBL = f"{MONITOR_DB}.file_distribution_buckets"
NAMESERVICE_PREFIX_TBL = f"{MONITOR_DB}.nameservice_prefixes"
NAMESERVICE_BAD_FILES_TBL = f"{MONITOR_DB}.nameservice_unexpected_files"
MANIFESTS_TBL = f"{MONITOR_DB}.manifest_stats"
PARTITIONS_TBL = f"{MONITOR_DB}.partition_skew_stats"

# File size buckets (bytes) used for the small-file / distribution histogram
SIZE_BUCKETS = [
    (0, 8 * 1024 * 1024, "<8MB"),
    (8 * 1024 * 1024, 32 * 1024 * 1024, "8-32MB"),
    (32 * 1024 * 1024, 64 * 1024 * 1024, "32-64MB"),
    (64 * 1024 * 1024, 128 * 1024 * 1024, "64-128MB"),
    (128 * 1024 * 1024, 256 * 1024 * 1024, "128-256MB"),
    (256 * 1024 * 1024, 512 * 1024 * 1024, "256-512MB"),
    (512 * 1024 * 1024, float("inf"), ">512MB"),
]


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("iceberg_metadata_monitor")
        .enableHiveSupport()
        .getOrCreate()
    )


def ensure_monitor_db(spark: SparkSession):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {MONITOR_DB}")


# --------------------------------------------------------------------------
# DISCOVERY: tell Iceberg tables apart from regular Hive tables
# --------------------------------------------------------------------------

def is_iceberg_table(spark: SparkSession, db: str, table: str) -> bool:
    """
    Iceberg sets table_type=ICEBERG as a Hive Metastore table property on
    every table it registers there. This is the standard, cheap way to tell
    an Iceberg table apart from a plain Hive/ORC/Parquet/Avro table without
    trying (and possibly failing) to read Iceberg metadata tables.
    """
    try:
        props = spark.sql(
            f"SHOW TBLPROPERTIES {HIVE_METASTORE_CATALOG}.{db}.{table}"
        ).collect()
        props_dict = {row["key"]: row["value"] for row in props}
        return props_dict.get("table_type", "").upper() == "ICEBERG"
    except Exception as e:
        print(f"[WARN] could not read tblproperties for {db}.{table}: {e}")
        return False


def list_databases(spark: SparkSession):
    rows = spark.sql(f"SHOW DATABASES").collect()
    # column name differs slightly across Spark versions (namespace / databaseName)
    key = "namespace" if "namespace" in rows[0].asDict() else list(rows[0].asDict().keys())[0]
    return [r[key] for r in rows]


def list_tables(spark: SparkSession, db: str):
    rows = spark.sql(f"SHOW TABLES IN {HIVE_METASTORE_CATALOG}.{db}").collect()
    return [r["tableName"] for r in rows if not r["isTemporary"]]


def discover_iceberg_tables_via_metastore_db(spark: SparkSession):
    """
    Single query against Hive's `sys` database (read-only views over the
    metastore backend: TBLS, DBS, TABLE_PARAMS) via HiveServer2, to find
    every table with table_type=ICEBERG in one round trip. This is the
    standard HMS property Iceberg sets on every table it registers -- doing
    the check in bulk here avoids issuing one SHOW TBLPROPERTIES per table,
    which doesn't scale to 1000s of tables.

    Also pulls sys.DBS to resolve db names, and OPTIONALLY filters to
    DATABASES_TO_SCAN if that list is set.
    """
    db_filter_sql = ""
    if DATABASES_TO_SCAN:
        quoted = ", ".join(f"'{d}'" for d in DATABASES_TO_SCAN)
        db_filter_sql = f"AND d.NAME IN ({quoted})"

    # metadata_location is ALSO always set by Iceberg on HMS tables --
    # OR'ing it in makes the check more robust across Iceberg/Hive versions
    # that may differ slightly in exactly which properties get set.
    query = f"""
        SELECT DISTINCT d.NAME AS db_name, t.TBL_NAME AS table_name
        FROM sys.TBLS t
        JOIN sys.DBS d ON t.DB_ID = d.DB_ID
        JOIN sys.TABLE_PARAMS tp ON t.TBL_ID = tp.TBL_ID
        WHERE (
            (tp.PARAM_KEY = 'table_type' AND UPPER(tp.PARAM_VALUE) = 'ICEBERG')
            OR tp.PARAM_KEY = 'metadata_location'
        )
        {db_filter_sql}
    """

    df = (
        spark.read.format("jdbc")
        .option("url", HMS_JDBC_URL)
        .option("driver", HMS_JDBC_DRIVER)
        .option("user", HMS_JDBC_USER)
        .option("password", HMS_JDBC_PASSWORD)
        .option("query", query)  # HiveServer2 JDBC generally prefers "query" over "dbtable" subquery wrapping
        .load()
    )

    rows = df.collect()
    discovered = [(r["db_name"], r["table_name"]) for r in rows]
    print(f"[INFO] discovered {len(discovered)} Iceberg tables via sys DB / HiveServer2 query")
    return discovered


def discover_iceberg_tables(spark: SparkSession):
    """
    Dispatches to the fast JDBC bulk-discovery path (recommended at scale)
    or the slower per-table SHOW TBLPROPERTIES path, per
    USE_METASTORE_DB_DISCOVERY. Returns a list of (db, table) tuples.
    """
    if USE_METASTORE_DB_DISCOVERY:
        return discover_iceberg_tables_via_metastore_db(spark)

    databases = DATABASES_TO_SCAN if DATABASES_TO_SCAN else list_databases(spark)
    discovered = []
    for db in databases:
        try:
            tables = list_tables(spark, db)
        except Exception as e:
            print(f"[WARN] could not list tables in database {db}: {e}")
            continue
        for table in tables:
            if is_iceberg_table(spark, db, table):
                discovered.append((db, table))
            else:
                print(f"[INFO] skipping non-Iceberg table {db}.{table}")
    print(f"[INFO] discovered {len(discovered)} Iceberg tables across {len(databases)} database(s)")
    return discovered


# --------------------------------------------------------------------------
# SNAPSHOTS
# --------------------------------------------------------------------------

def collect_snapshot_stats(spark: SparkSession, db: str, table: str, run_ts: str, run_date: str) -> DataFrame:
    full_name = f"{ICEBERG_CATALOG}.{db}.{table}"
    snaps = spark.sql(f"SELECT * FROM {full_name}.snapshots")

    snaps = (
        snaps.withColumn("table_name", F.lit(f"{db}.{table}"))
        .withColumn("run_ts", F.lit(run_ts))
        .withColumn("run_date", F.lit(run_date))
    )

    # keep it to the columns that matter for a dashboard (avoid huge summary/manifest_list blobs)
    cols = [c for c in ["committed_at", "snapshot_id", "parent_id", "operation",
                         "manifest_list", "table_name", "run_ts", "run_date"] if c in snaps.columns]
    return snaps.select(*cols)


# --------------------------------------------------------------------------
# FILES: size distribution, skew, nameservice check
# --------------------------------------------------------------------------

def collect_file_stats(spark: SparkSession, db: str, table: str, run_ts: str, run_date: str):
    full_name = f"{ICEBERG_CATALOG}.{db}.{table}"
    files = spark.sql(f"SELECT * FROM {full_name}.files")
    files.cache()

    # ---- summary stats (skewness/stddev on file sizes) ----
    summary = files.agg(
        F.count("*").alias("file_count"),
        F.sum("file_size_in_bytes").alias("total_size_bytes"),
        F.avg("file_size_in_bytes").alias("avg_size_bytes"),
        F.min("file_size_in_bytes").alias("min_size_bytes"),
        F.max("file_size_in_bytes").alias("max_size_bytes"),
        F.stddev("file_size_in_bytes").alias("stddev_size_bytes"),
        F.skewness("file_size_in_bytes").alias("skewness_size"),
        F.expr("percentile_approx(file_size_in_bytes, 0.5)").alias("median_size_bytes"),
        F.sum(F.when(F.col("file_size_in_bytes") < 32 * 1024 * 1024, 1).otherwise(0)).alias("small_files_lt_32mb"),
    ).withColumn("table_name", F.lit(f"{db}.{table}")) \
     .withColumn("run_ts", F.lit(run_ts)) \
     .withColumn("run_date", F.lit(run_date))

    # ---- size distribution histogram (for a bar chart) ----
    bucket_expr = F.when(F.lit(False), F.lit(None))  # placeholder, built below
    for lo, hi, label in SIZE_BUCKETS:
        hi_cond = F.col("file_size_in_bytes") < F.lit(hi) if hi != float("inf") else F.lit(True)
        cond = (F.col("file_size_in_bytes") >= F.lit(lo)) & hi_cond
        bucket_expr = bucket_expr.when(cond, F.lit(label))

    dist = (
        files.withColumn("size_bucket", bucket_expr)
        .groupBy("size_bucket")
        .agg(F.count("*").alias("file_count"), F.sum("file_size_in_bytes").alias("total_bytes"))
        .withColumn("table_name", F.lit(f"{db}.{table}"))
        .withColumn("run_ts", F.lit(run_ts))
        .withColumn("run_date", F.lit(run_date))
    )

    # ---- nameservice / prefix discovery ----
    # Extract the scheme+authority off every file path, e.g.
    #   hdfs://nameservice1/warehouse/db/table/data/f.parquet -> hdfs://nameservice1
    # Files with no matching scheme (bare relative paths) get labelled explicitly
    # rather than silently dropped, since that itself is worth surfacing.
    path_col = "file_path" if "file_path" in files.columns else "content"  # spark iceberg uses file_path

    prefixed = files.withColumn(
        "nameservice_prefix",
        F.regexp_extract(F.col(path_col), NAMESERVICE_PREFIX_REGEX, 1),
    ).withColumn(
        "nameservice_prefix",
        F.when(F.col("nameservice_prefix") == "", F.lit("(NO_SCHEME/RELATIVE_PATH)"))
         .otherwise(F.col("nameservice_prefix")),
    )

    expected_list = F.array(*[F.lit(ns) for ns in EXPECTED_NAMESERVICES]) if EXPECTED_NAMESERVICES else F.array()

    # one row per DISTINCT prefix found for this table, with file counts --
    # answers "what nameservice names/prefixes exist across this table's files"
    ns_prefix_summary = (
        prefixed.groupBy("nameservice_prefix")
        .agg(
            F.count("*").alias("file_count"),
            F.sum("file_size_in_bytes").alias("total_bytes"),
        )
        .withColumn(
            "is_expected",
            F.array_contains(expected_list, F.col("nameservice_prefix")),
        )
        .withColumn("table_name", F.lit(f"{db}.{table}"))
        .withColumn("run_ts", F.lit(run_ts))
        .withColumn("run_date", F.lit(run_date))
    )

    # drill-down list of individual files under any prefix NOT in the expected
    # list (skip this filter / set EXPECTED_NAMESERVICES=[] if you just want
    # visibility into every prefix without judging any of them as "bad")
    ns_unexpected_files = (
        prefixed.filter(~F.array_contains(expected_list, F.col("nameservice_prefix")))
        .select(F.col(path_col).alias("file_path"), "nameservice_prefix", "file_size_in_bytes")
        .withColumn("table_name", F.lit(f"{db}.{table}"))
        .withColumn("run_ts", F.lit(run_ts))
        .withColumn("run_date", F.lit(run_date))
    )

    files.unpersist()
    return summary, dist, ns_prefix_summary, ns_unexpected_files


# --------------------------------------------------------------------------
# MANIFESTS
# --------------------------------------------------------------------------

def collect_manifest_stats(spark: SparkSession, db: str, table: str, run_ts: str, run_date: str) -> DataFrame:
    full_name = f"{ICEBERG_CATALOG}.{db}.{table}"
    manifests = spark.sql(f"SELECT * FROM {full_name}.manifests")

    stats = manifests.agg(
        F.count("*").alias("manifest_count"),
        F.sum("added_data_files_count").alias("total_added_data_files"),
        F.sum("existing_data_files_count").alias("total_existing_data_files"),
        F.sum("deleted_data_files_count").alias("total_deleted_data_files"),
        F.avg("added_data_files_count").alias("avg_added_files_per_manifest"),
    ).withColumn("table_name", F.lit(f"{db}.{table}")) \
     .withColumn("run_ts", F.lit(run_ts)) \
     .withColumn("run_date", F.lit(run_date))

    return stats


# --------------------------------------------------------------------------
# PARTITIONS: record-count / size skew across partitions
# --------------------------------------------------------------------------

def collect_partition_skew(spark: SparkSession, db: str, table: str, run_ts: str, run_date: str) -> DataFrame:
    full_name = f"{ICEBERG_CATALOG}.{db}.{table}"
    try:
        parts = spark.sql(f"SELECT * FROM {full_name}.partitions")
    except Exception as e:
        print(f"[WARN] could not read partitions metadata table for {db}.{table}: {e}")
        return None

    if "record_count" not in parts.columns:
        print(f"[WARN] {db}.{table}.partitions has no record_count column (unpartitioned table?)")
        return None

    agg = parts.agg(
        F.count("*").alias("partition_count"),
        F.avg("record_count").alias("avg_records_per_partition"),
        F.min("record_count").alias("min_records_per_partition"),
        F.max("record_count").alias("max_records_per_partition"),
        F.stddev("record_count").alias("stddev_records_per_partition"),
        F.skewness("record_count").alias("skewness_records_per_partition"),
    )

    row = agg.collect()[0]
    avg_v = row["avg_records_per_partition"] or 0
    max_v = row["max_records_per_partition"] or 0
    skew_ratio = (max_v / avg_v) if avg_v else None

    return agg.withColumn("max_to_avg_ratio", F.lit(skew_ratio)) \
        .withColumn("table_name", F.lit(f"{db}.{table}")) \
        .withColumn("run_ts", F.lit(run_ts)) \
        .withColumn("run_date", F.lit(run_date))


# --------------------------------------------------------------------------
# WRITE HELPERS
# --------------------------------------------------------------------------

def write_append(df: DataFrame, target_table: str):
    if df is None or df.rdd.isEmpty():
        return
    (
        df.write.format("hive")
        .mode("append")
        .partitionBy("run_date")
        .saveAsTable(target_table)
        if not spark_table_exists(target_table)
        else df.write.mode("append").insertInto(target_table)
    )


def spark_table_exists(table_name: str) -> bool:
    db, tbl = table_name.split(".")
    return spark._jsparkSession.catalog().tableExists(db, tbl)  # noqa (works across recent Spark versions)


# --------------------------------------------------------------------------
# MAIN
# --------------------------------------------------------------------------

def main():
    global spark
    spark = get_spark()
    ensure_monitor_db(spark)

    run_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    run_date = datetime.now().strftime("%Y-%m-%d")

    tables = TABLES_TO_MONITOR if TABLES_TO_MONITOR else discover_iceberg_tables(spark)

    if not tables:
        print("[WARN] no Iceberg tables to process (check DATABASES_TO_SCAN / TABLES_TO_MONITOR)")

    for db, table in tables:
        print(f"[INFO] Processing {db}.{table} ...")
        try:
            snap_df = collect_snapshot_stats(spark, db, table, run_ts, run_date)
            write_append(snap_df, SNAPSHOTS_TBL)

            file_summary, file_dist, ns_prefix_summary, ns_unexpected_files = collect_file_stats(
                spark, db, table, run_ts, run_date
            )
            write_append(file_summary, FILES_SUMMARY_TBL)
            write_append(file_dist, FILES_DETAIL_TBL)
            write_append(ns_prefix_summary, NAMESERVICE_PREFIX_TBL)
            write_append(ns_unexpected_files, NAMESERVICE_BAD_FILES_TBL)

            manifest_df = collect_manifest_stats(spark, db, table, run_ts, run_date)
            write_append(manifest_df, MANIFESTS_TBL)

            partition_df = collect_partition_skew(spark, db, table, run_ts, run_date)
            if partition_df is not None:
                write_append(partition_df, PARTITIONS_TBL)

            print(f"[INFO] Done: {db}.{table}")
        except Exception as e:
            print(f"[ERROR] Failed processing {db}.{table}: {e}")
            continue

    spark.stop()


if __name__ == "__main__":
    main()
