# Python transformation: lands 1996 orders in the target schema.
# The catalog/schema are read ONLY from the pipeline `configuration` map
# (set per bundle target in resources/sdp_conf_demo.pipeline.yml),
# so deploying with a different target repoints this table automatically.
import dlt
from pyspark.sql import functions as F

catalog = spark.conf.get("catalog")
schema = spark.conf.get("schema")



@dlt.materialized_view(name=f"{catalog}.{schema}.orders_source")
def orders_source():
    return (
        spark.table("samples.tpch.orders")
        .where(F.year("o_orderdate") == 1996)
        .select("o_orderdate", "o_totalprice")
    )
