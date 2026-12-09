# Python transformation for sdp_job_params_demo.
#
# HOW THE VALUES GET HERE:
#   databricks.yml per-target variables (catalog / schema)
#     -> resources/sdp_job_params_demo.pipeline.yml pipeline `configuration` map
#       -> spark.conf.get() below.
#
# NOTE: a job's pipeline-task Parameters can ONLY be read by SQL sources
# (`:name`). Python cannot read them, so this file reads the pipeline
# Configuration map, which the bundle sets from the same per-environment
# bundle variables. sales_agg.sql wraps the Python output so it is ALSO
# published under the job-passed catalog/schema.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("catalog")
schema = spark.conf.get("schema")


@dp.materialized_view(name=f"{catalog}.{schema}.sales_source")
def sales_source():
    """Lands 1996 orders in the env schema (shared base for both files)."""
    return (
        spark.table("samples.tpch.orders")
        .where(F.year("o_orderdate") == 1996)
        .select("o_orderdate", "o_totalprice")
    )


@dp.materialized_view(name=f"{catalog}.{schema}.sales_agg_py_base")
def sales_agg_py_base():
    """Python aggregation published via the configuration values."""
    return (
        spark.table(f"{catalog}.{schema}.sales_source")
        .groupBy(F.month("o_orderdate").alias("order_month"))
        .agg(
            F.count("*").alias("order_count"),
            F.round(F.sum("o_totalprice"), 2).alias("total_price"),
        )
        .withColumn("param_catalog", F.lit(catalog))
        .withColumn("param_schema", F.lit(schema))
    )
