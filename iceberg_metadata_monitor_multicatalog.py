"""
iceberg_metadata_monitor_multicatalog.py

Config-driven Iceberg observability accelerator. Monitors Iceberg tables
across MULTIPLE catalogs -- on-prem Hive Metastore, REST catalogs
(Databricks Unity Catalog, Snowflake Horizon/Open Catalog, Apache Polaris),
and AWS Glue -- from a single codebase, writing everything into a common set
of Hive tables for dashboarding.

WHY THIS WORKS WITH ONE CODEBASE:
Iceberg's metadata tables ($snapshots, $files, $manifests, $partitions) are
computed client-side from each table's metadata.json -- NOT by the catalog
itself. So once Spark has a working catalog reference (hive, rest, or glue),
every collection function below is IDENTICAL regardless of which platform
the table actually lives on. Only two things vary by catalog:
  1. Connection/auth config (see CATALOGS registry below)
  2. Discovery -- how we get the initial list of Iceberg tables

DISCOVERY STRATEGY BY CATALOG TYPE:
  - hive: bulk query against Hive's `sys` DB via HiveServer2 (see single-
    catalog script for background) -- needed because a Hive Metastore
    database mixes Iceberg and non-Iceberg tables.
  - rest: native SHOW NAMESPACES / SHOW TABLES via the registered Spark
    catalog -- no filtering needed, a REST catalog by spec only manages
    Iceberg tables.
  - glue: bulk boto3 get_tables() per database, filtering on the
    table_type=ICEBERG parameter Glue stores per table -- one paginated
    API call per database returns full table objects (including
    parameters), so no per-table round trip needed, same as the sys DB
    approach for Hive.

PREREQUISITES per catalog type (pass via --packages on spark-submit):
  - hive  : org.apache.hive:hive-jdbc:<version>  (for sys DB discovery)
  - rest  : nothing extra beyond iceberg-spark-runtime
  - glue  : org.apache.iceberg:iceberg-aws-bundle:<version>, and `boto3`
            available in the driver's Python env for discovery

Usage:
    spark-submit \
        --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,\
org.apache.hive:hive-jdbc:3.1.3,org.apache.iceberg:iceberg-aws-bundle:1.6.1 \
        iceberg_metadata_monitor_multicatalog.py
"""

from datetime import datetime

import boto3
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

# --------------------------------------------------------------------------
# CATALOG REGISTRY -- add/remove catalogs here, nothing else needs to change
# --------------------------------------------------------------------------
#
# Each entry:
#   name       -- the name Spark will register this catalog under, e.g.
#                 tables are addressed as {name}.{db}.{table}
#   type       -- "hive" | "rest" | "glue"  (drives discovery + spark_conf)
#   spark_conf -- dict of spark.sql.catalog.{name}.<key> = value settings.
#                 "type"/"catalog-impl" etc. go here verbatim.
#   discovery  -- config specific to how we enumerate this catalog's
#                 Iceberg tables (see per-type notes above)

CATALOGS = [
    {
        "name": "onprem_hive",
        "type": "hive",
        "spark_conf": {
            "type": "hive",
        },
        "discovery": {
            "databases": ["analytics"],  # None = scan every DB in sys.DBS
            "hms_jdbc_url": "jdbc:hive2://your-hiveserver2-host:10000/default",
            "hms_jdbc_driver": "org.apache.hive.jdbc.HiveDriver",
            "hms_jdbc_user": "your_hive_user",
            "hms_jdbc_password": "CHANGE_ME",
        },
    },
    {
        "name": "databricks_uc",
        "type": "rest",
        "spark_conf": {
            "type": "rest",
            "uri": "https://<workspace-host>/api/2.1/unity-catalog/iceberg-rest",
            "token": "CHANGE_ME_OAUTH_TOKEN",
            "warehouse": "<unity-catalog-name>",
            # Azure workspaces: auth against the Entra token endpoint instead
            # of the Databricks OIDC endpoint -- see Databricks docs, this
            # may need a custom AuthManager rather than a static token.
        },
        "discovery": {
            "namespaces": None,  # None = discover via SHOW NAMESPACES
        },
    },
    {
        "name": "snowflake_horizon",
        "type": "rest",
        "spark_conf": {
            "type": "rest",
            "uri": "https://<account>.snowflakecomputing.com/polaris/api/catalog",
            "credential": "CHANGE_ME_CLIENT_ID:CHANGE_ME_CLIENT_SECRET",
            "warehouse": "<catalog_name>",
            "scope": "PRINCIPAL_ROLE:ALL",
        },
        "discovery": {
            "namespaces": None,
        },
    },
    {
        "name": "aws_glue",
        "type": "glue",
        "spark_conf": {
            "catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
            "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            "warehouse": "s3://your-bucket/warehouse",
        },
        "discovery": {
            "databases": ["analytics"],  # None = scan every Glue database
            "region": "us-east-1",
        },
    },
]

# Prefixes you EXPECT to see across ALL catalogs -- covers HDFS nameservices
# AND cloud storage buckets/containers. Used only to flag unexpected ones;
# every distinct prefix found is still reported regardless of this list.
EXPECTED_STORAGE_PREFIXES = [
    "hdfs://nameservice1",
    "s3://your-primary-bucket",
    "abfss://container@youraccount.dfs.core.windows.net",
]

# Regex to pull "scheme://authority" off any file path -- works unchanged
# for hdfs://, s3://, s3a://, abfss://, gs://, viewfs://, etc.
STORAGE_PREFIX_REGEX = r"^([a-zA-Z][a-zA-Z0-9+.-]*://[^/]+)"

# Hive database/tables where monitoring output is written (same target
# regardless of which source catalog data came from)
MONITOR_DB = "iceberg_monitoring"
SNAPSHOTS_TBL = f"{MONITOR_DB}.snapshot_stats"
FILES_SUMMARY_TBL = f"{MONITOR_DB}.file_stats_summary"
FILES_DETAIL_TBL = f"{MONITOR_DB}.file_distribution_buckets"
STORAGE_PREFIX_TBL = f"{MONITOR_DB}.storage_prefixes"
STORAGE_UNEXPECTED_FILES_TBL = f"{MONITOR_DB}.storage_unexpected_files"
MANIFESTS_TBL = f"{MONITOR_DB}.manifest_stats"
PARTITIONS_TBL = f"{MONITOR_DB}.partition_skew_stats"

SIZE_BUCKETS = [
    (0, 8 * 1024 * 1024, "<8MB"),
    (8 * 1024 * 1024, 32 * 1024 * 1024, "8-32MB"),
    (32 * 1024 * 1024, 64 * 1024 * 1024, "32-64MB"),
    (64 * 1024 * 1024, 128 * 1024 * 1024, "64-128MB"),
    (128 * 1024 * 1024, 256 * 1024 * 1024, "128-256MB"),
    (256 * 1024 * 1024, 512 * 1024 * 1024, "256-512MB"),
    (512 * 1024 * 1024, float("inf"), ">512MB"),
]


# --------------------------------------------------------------------------
# SPARK SESSION -- registers every catalog in CATALOGS dynamically
# --------------------------------------------------------------------------

def get_spark() -> SparkSession:
    builder = SparkSession.builder.appName("iceberg_metadata_monitor_multicatalog").enableHiveSupport()
    for cat in CATALOGS:
        name = cat["name"]
        builder = builder.config(f"spark.sql.catalog.{name}", "org.apache.iceberg.spark.SparkCatalog")
        for key, value in cat["spark_conf"].items():
            builder = builder.config(f"spark.sql.catalog.{name}.{key}", value)
    return builder.getOrCreate()


def ensure_monitor_db(spark: SparkSession):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {MONITOR_DB}")


# --------------------------------------------------------------------------
# DISCOVERY -- one adapter per catalog type
# --------------------------------------------------------------------------

def discover_hive(spark: SparkSession, cat: dict):
    d = cat["discovery"]
    db_filter_sql = ""
    if d.get("databases"):
        quoted = ", ".join(f"'{x}'" for x in d["databases"])
        db_filter_sql = f"AND db.NAME IN ({quoted})"

    query = f"""
        SELECT DISTINCT db.NAME AS db_name, t.TBL_NAME AS table_name
        FROM sys.TBLS t
        JOIN sys.DBS db ON t.DB_ID = db.DB_ID
        JOIN sys.TABLE_PARAMS tp ON t.TBL_ID = tp.TBL_ID
        WHERE (
            (tp.PARAM_KEY = 'table_type' AND UPPER(tp.PARAM_VALUE) = 'ICEBERG')
            OR tp.PARAM_KEY = 'metadata_location'
        )
        {db_filter_sql}
    """

    df = (
        spark.read.format("jdbc")
        .option("url", d["hms_jdbc_url"])
        .option("driver", d["hms_jdbc_driver"])
        .option("user", d["hms_jdbc_user"])
        .option("password", d["hms_jdbc_password"])
        .option("query", query)
        .load()
    )
    return [(r["db_name"], r["table_name"]) for r in df.collect()]


def discover_rest(spark: SparkSession, cat: dict):
    """
    REST catalogs only manage Iceberg tables by spec, so no Iceberg/non-
    Iceberg filtering is needed -- just enumerate namespaces and tables via
    the Spark catalog session, which already carries the auth/connection
    config from spark_conf. Note: assumes single-level namespaces; extend
    with recursive SHOW NAMESPACES IN {catalog}.{ns} if your catalog uses
    nested namespaces (e.g. multi-level schema paths).
    """
    name = cat["name"]
    d = cat["discovery"]

    if d.get("namespaces"):
        namespaces = d["namespaces"]
    else:
        rows = spark.sql(f"SHOW NAMESPACES IN {name}").collect()
        key = list(rows[0].asDict().keys())[0] if rows else "namespace"
        namespaces = [r[key] for r in rows]

    discovered = []
    for ns in namespaces:
        try:
            tables = spark.sql(f"SHOW TABLES IN {name}.{ns}").collect()
            discovered.extend((ns, r["tableName"]) for r in tables if not r["isTemporary"])
        except Exception as e:
            print(f"[WARN] [{name}] could not list tables in namespace {ns}: {e}")
    return discovered


def discover_glue(cat: dict):
    """
    Single paginated boto3 call per database returns full table objects
    (including Parameters), so filtering on table_type=ICEBERG needs no
    extra per-table round trip -- same efficiency profile as the Hive sys
    DB / HiveServer2 approach.
    """
    d = cat["discovery"]
    glue = boto3.client("glue", region_name=d.get("region"))

    if d.get("databases"):
        databases = d["databases"]
    else:
        databases = []
        paginator = glue.get_paginator("get_databases")
        for page in paginator.paginate():
            databases.extend(db["Name"] for db in page["DatabaseList"])

    discovered = []
    paginator = glue.get_paginator("get_tables")
    for db in databases:
        try:
            for page in paginator.paginate(DatabaseName=db):
                for tbl in page["TableList"]:
                    params = tbl.get("Parameters", {})
                    if params.get("table_type", "").upper() == "ICEBERG":
                        discovered.append((db, tbl["Name"]))
        except Exception as e:
            print(f"[WARN] [glue] could not list tables in database {db}: {e}")
    return discovered


def discover_catalog(spark: SparkSession, cat: dict):
    if cat["type"] == "hive":
        result = discover_hive(spark, cat)
    elif cat["type"] == "rest":
        result = discover_rest(spark, cat)
    elif cat["type"] == "glue":
        result = discover_glue(cat)
    else:
        raise ValueError(f"Unknown catalog type: {cat['type']}")
    print(f"[INFO] [{cat['name']}] discovered {len(result)} Iceberg tables")
    return result


# --------------------------------------------------------------------------
# COLLECTION -- identical logic regardless of catalog type
# --------------------------------------------------------------------------

def tag(df: DataFrame, catalog_name: str, catalog_type: str, db: str, table: str, run_ts: str, run_date: str) -> DataFrame:
    return (
        df.withColumn("catalog_name", F.lit(catalog_name))
        .withColumn("catalog_type", F.lit(catalog_type))
        .withColumn("table_name", F.lit(f"{db}.{table}"))
        .withColumn("run_ts", F.lit(run_ts))
        .withColumn("run_date", F.lit(run_date))
    )


def collect_snapshot_stats(spark, full_name, catalog_name, catalog_type, db, table, run_ts, run_date):
    snaps = spark.sql(f"SELECT * FROM {full_name}.snapshots")
    cols = [c for c in ["committed_at", "snapshot_id", "parent_id", "operation", "manifest_list"] if c in snaps.columns]
    return tag(snaps.select(*cols), catalog_name, catalog_type, db, table, run_ts, run_date)


def collect_file_stats(spark, full_name, catalog_name, catalog_type, db, table, run_ts, run_date):
    files = spark.sql(f"SELECT * FROM {full_name}.files")
    files.cache()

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
    )
    summary = tag(summary, catalog_name, catalog_type, db, table, run_ts, run_date)

    bucket_expr = F.when(F.lit(False), F.lit(None))
    for lo, hi, label in SIZE_BUCKETS:
        hi_cond = F.col("file_size_in_bytes") < F.lit(hi) if hi != float("inf") else F.lit(True)
        cond = (F.col("file_size_in_bytes") >= F.lit(lo)) & hi_cond
        bucket_expr = bucket_expr.when(cond, F.lit(label))

    dist = files.withColumn("size_bucket", bucket_expr).groupBy("size_bucket").agg(
        F.count("*").alias("file_count"), F.sum("file_size_in_bytes").alias("total_bytes")
    )
    dist = tag(dist, catalog_name, catalog_type, db, table, run_ts, run_date)

    path_col = "file_path" if "file_path" in files.columns else "content"
    prefixed = files.withColumn(
        "storage_prefix", F.regexp_extract(F.col(path_col), STORAGE_PREFIX_REGEX, 1)
    ).withColumn(
        "storage_prefix",
        F.when(F.col("storage_prefix") == "", F.lit("(NO_SCHEME/RELATIVE_PATH)")).otherwise(F.col("storage_prefix")),
    )
    expected_list = F.array(*[F.lit(p) for p in EXPECTED_STORAGE_PREFIXES]) if EXPECTED_STORAGE_PREFIXES else F.array()

    prefix_summary = (
        prefixed.groupBy("storage_prefix")
        .agg(F.count("*").alias("file_count"), F.sum("file_size_in_bytes").alias("total_bytes"))
        .withColumn("is_expected", F.array_contains(expected_list, F.col("storage_prefix")))
    )
    prefix_summary = tag(prefix_summary, catalog_name, catalog_type, db, table, run_ts, run_date)

    unexpected_files = (
        prefixed.filter(~F.array_contains(expected_list, F.col("storage_prefix")))
        .select(F.col(path_col).alias("file_path"), "storage_prefix", "file_size_in_bytes")
    )
    unexpected_files = tag(unexpected_files, catalog_name, catalog_type, db, table, run_ts, run_date)

    files.unpersist()
    return summary, dist, prefix_summary, unexpected_files


def collect_manifest_stats(spark, full_name, catalog_name, catalog_type, db, table, run_ts, run_date):
    manifests = spark.sql(f"SELECT * FROM {full_name}.manifests")
    stats = manifests.agg(
        F.count("*").alias("manifest_count"),
        F.sum("added_data_files_count").alias("total_added_data_files"),
        F.sum("existing_data_files_count").alias("total_existing_data_files"),
        F.sum("deleted_data_files_count").alias("total_deleted_data_files"),
        F.avg("added_data_files_count").alias("avg_added_files_per_manifest"),
    )
    return tag(stats, catalog_name, catalog_type, db, table, run_ts, run_date)


def collect_partition_skew(spark, full_name, catalog_name, catalog_type, db, table, run_ts, run_date):
    try:
        parts = spark.sql(f"SELECT * FROM {full_name}.partitions")
    except Exception as e:
        print(f"[WARN] [{catalog_name}] could not read partitions for {db}.{table}: {e}")
        return None
    if "record_count" not in parts.columns:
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
    agg = agg.withColumn("max_to_avg_ratio", F.lit(skew_ratio))
    return tag(agg, catalog_name, catalog_type, db, table, run_ts, run_date)


# --------------------------------------------------------------------------
# WRITE HELPERS
# --------------------------------------------------------------------------

def spark_table_exists(spark: SparkSession, table_name: str) -> bool:
    db, tbl = table_name.split(".")
    return spark._jsparkSession.catalog().tableExists(db, tbl)  # noqa


def write_append(spark: SparkSession, df: DataFrame, target_table: str):
    if df is None or df.rdd.isEmpty():
        return
    if not spark_table_exists(spark, target_table):
        df.write.format("hive").mode("append").partitionBy("run_date").saveAsTable(target_table)
    else:
        df.write.mode("append").insertInto(target_table)


# --------------------------------------------------------------------------
# MAIN
# --------------------------------------------------------------------------

def main():
    spark = get_spark()
    ensure_monitor_db(spark)

    run_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    run_date = datetime.now().strftime("%Y-%m-%d")

    for cat in CATALOGS:
        name, ctype = cat["name"], cat["type"]
        print(f"[INFO] === Catalog: {name} ({ctype}) ===")
        try:
            tables = discover_catalog(spark, cat)
        except Exception as e:
            print(f"[ERROR] discovery failed for catalog {name}: {e}")
            continue

        for db, table in tables:
            full_name = f"{name}.{db}.{table}"
            print(f"[INFO] Processing {full_name} ...")
            try:
                snap_df = collect_snapshot_stats(spark, full_name, name, ctype, db, table, run_ts, run_date)
                write_append(spark, snap_df, SNAPSHOTS_TBL)

                file_summary, file_dist, prefix_summary, unexpected_files = collect_file_stats(
                    spark, full_name, name, ctype, db, table, run_ts, run_date
                )
                write_append(spark, file_summary, FILES_SUMMARY_TBL)
                write_append(spark, file_dist, FILES_DETAIL_TBL)
                write_append(spark, prefix_summary, STORAGE_PREFIX_TBL)
                write_append(spark, unexpected_files, STORAGE_UNEXPECTED_FILES_TBL)

                manifest_df = collect_manifest_stats(spark, full_name, name, ctype, db, table, run_ts, run_date)
                write_append(spark, manifest_df, MANIFESTS_TBL)

                partition_df = collect_partition_skew(spark, full_name, name, ctype, db, table, run_ts, run_date)
                if partition_df is not None:
                    write_append(spark, partition_df, PARTITIONS_TBL)

                print(f"[INFO] Done: {full_name}")
            except Exception as e:
                print(f"[ERROR] failed processing {full_name}: {e}")
                continue

    spark.stop()


if __name__ == "__main__":
    main()
