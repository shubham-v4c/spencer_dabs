# =====================================================================================
# Spencer Stuart - S3 ingestion (Spark Declarative Pipeline version)
# =====================================================================================
# What this file does
#   Reads config/ingestion_config.yml and declares ONE Databricks table per table folder
#   of every active dataset, with the table name taken from the config,
#   e.g. folder .../whole/customer/ -> table customer_spencer.
#   The pipeline engine then runs all tables in parallel and shows them in the graph.
#
# Two load types (set per dataset in the config with `load_type`)
#   snapshot    Every date= folder is a full copy of the table.
#               -> MATERIALIZED VIEW, recomputed from the latest date= folder on every run
#                  (full replace: no appends, no duplicates across runs).
#   incremental Every date= folder holds only new / changed records.
#               -> STREAMING TABLE. Auto Loader reads only files it has not seen before
#                  (it remembers loaded files in a checkpoint managed by the pipeline),
#                  and AUTO CDC upserts them by key, keeping the newest version
#                  (scd_type 1) or the full history (scd_type 2).
#
# Pipeline settings used (Pipeline > Settings > Configuration)
#   config_path    Full workspace path of the YAML config file (required).
#   snapshot_date  yyyymmdd partition to load for SNAPSHOT datasets. Leave unset = latest.
#
# Expected source layout:  <source_root>/<folder>/date=<yyyymmdd>/<data files>
# =====================================================================================

import yaml                                  # Reads the YAML config file
from pyspark import pipelines as dp          # Spark Declarative Pipelines API
from pyspark.sql import functions as F       # Spark column functions

# -------------------------------------------------------------------------------------
# 1. Read pipeline settings and the YAML config
# -------------------------------------------------------------------------------------
CONFIG_PATH = spark.conf.get("config_path")
SNAPSHOT_DATE = spark.conf.get("snapshot_date", "")   # "" = use the latest partition

with open(CONFIG_PATH, "r") as f:
    SOURCES = [s for s in yaml.safe_load(f)["sources"] if s["is_active"]]


# -------------------------------------------------------------------------------------
# 2. Helpers
# -------------------------------------------------------------------------------------
def latest_snapshot_date(table_path):
    """Newest yyyymmdd from the date=<yyyymmdd> folders of one table (folder names only,
    no data files are opened)."""
    return max(f.name.strip("/").split("=", 1)[1] for f in dbutils.fs.ls(table_path) if f.name.startswith("date="))


def add_tracking_columns(df):
    """Business columns unchanged + audit columns taken from the file path.
    e.g. .../whole/customer_us/date=20261109/part-0001.parquet"""
    file_path = F.col("_metadata.file_path")
    return df.select(
        "*",
        file_path.alias("_source_file"),
        F.to_date(F.regexp_extract(file_path, r"/date=(\d{8})/", 1), "yyyyMMdd").alias("_snapshot_date"),
        F.current_timestamp().alias("_ingested_at"),
    )


# -------------------------------------------------------------------------------------
# 3. Snapshot table -> materialized view (full replace from the latest date= partition)
#    (factory functions are used so each table keeps its own settings;
#     a plain for-loop body would make every table use the last loop values)
# -------------------------------------------------------------------------------------
def create_snapshot_table(src, folder, table):
    table_path = f"{src['source_root'].rstrip('/')}/{folder}"        # .../whole/customer

    @dp.materialized_view(name=f"{src['target_schema']}.{table}", comment=src.get("description"))
    def snapshot_table():
        snapshot = SNAPSHOT_DATE or latest_snapshot_date(table_path)
        df = (
            spark.read.format(src["file_format"])
            .options(**(src.get("reader_options") or {}))
            .load(f"{table_path}/date={snapshot}/")
        )
        return add_tracking_columns(df)


# -------------------------------------------------------------------------------------
# 4. Incremental table -> Auto Loader feed + AUTO CDC into a streaming table
# -------------------------------------------------------------------------------------
def create_incremental_table(src, folder, table):
    table_path = f"{src['source_root'].rstrip('/')}/{folder}"        # .../whole/transactions
    target_table = f"{src['target_schema']}.{table}"
    feed_name = f"{table}_new_files"

    # 4a. Temporary view (not stored): new files from ALL date= folders of this table.
    #     Auto Loader only returns files it has not loaded in an earlier run.
    @dp.temporary_view(name=feed_name)
    def new_files():
        df = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", src["file_format"])
            .option("cloudFiles.partitionColumns", "")          # don't add an extra `date` column from date=...;
                                                                # _snapshot_date below already holds it
            .options(**(src.get("reader_options") or {}))
            .load(f"{table_path}/date=*/")
        )
        return add_tracking_columns(df)

    # 4b. Target streaming table + AUTO CDC flow: insert new keys, update existing keys
    #     with the newest version (decided by `sequence_by`).
    dp.create_streaming_table(name=target_table, comment=src.get("description"))
    dp.create_auto_cdc_flow(
        target=target_table,
        source=feed_name,
        keys=src["keys"],
        sequence_by=src["sequence_by"],
        stored_as_scd_type=src.get("scd_type", 1),
    )


# -------------------------------------------------------------------------------------
# 5. Declare one table for every table folder of every active dataset
# -------------------------------------------------------------------------------------
for src in SOURCES:
    for t in src["tables"]:
        if src["load_type"] == "incremental":
            create_incremental_table(src, t["folder"], t["name"])
        else:
            create_snapshot_table(src, t["folder"], t["name"])
