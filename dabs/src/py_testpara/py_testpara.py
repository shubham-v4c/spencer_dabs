from pyspark import pipelines as dp
catalog = spark.conf.get("catalog")
schema = spark.conf.get("schema")
@dp.table
def target_table():
    return spark.read.table(f"{catalog}.{schema}.usa_cust")