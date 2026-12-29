# Databricks notebook source
# Retail medallion: two source batches, deterministic latest-key selection.
from pyspark.sql import functions as F, Window

dbutils.widgets.text("source_path", "")
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "retail_demo")
source = dbutils.widgets.get("source_path").rstrip("/")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
if not source or not all(x.isidentifier() for x in (catalog, schema)):
    raise ValueError("Supply a source path and simple catalog/schema identifiers")
namespace = f"{catalog}.{schema}"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")

# COMMAND ----------
def write(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{namespace}.{name}")

def read_batches(first, second, columns):
    # Select only the fields needed by the lakehouse.
    return (spark.read.parquet(f"{source}/{first}").select(*columns).withColumn("_batch",F.lit(1))
        .unionByName(spark.read.parquet(f"{source}/{second}").select(*columns).withColumn("_batch",F.lit(2))))

def latest(df, key):
    # Fail on conflicting duplicates within a batch instead of choosing arbitrarily.
    unique = df.dropDuplicates()
    if unique.groupBy(key,"_batch").count().filter("count > 1").limit(1).count():
        raise ValueError(f"Conflicting rows for {key} in same batch")
    w = Window.partitionBy(key).orderBy(F.desc("_batch"))
    return unique.withColumn("_rn",F.row_number().over(w)).filter("_rn = 1").drop("_rn","_batch")

orders = read_batches("orders_first.parquet","orders_second.parquet",
                     ["order_id","customer_id","product_id","order_date","quantity","total_amount"])
customers = read_batches("customer_first.parquet","customers_second.parquet",
                        ["customer_id","city","state"])
products = read_batches("products_first.parquet","products_second.parquet",
                       ["product_id","product_name","category","brand","price"])
for name, df in [("bronze_orders",orders),("bronze_customers",customers),("bronze_products",products)]:
    write(df,name)

# COMMAND ----------
null_orders = orders.filter(F.col("order_id").isNull()).drop("_batch")
orders = latest(orders.filter(F.col("order_id").isNotNull()),"order_id")
customers = latest(customers.filter(F.col("customer_id").isNotNull()),"customer_id")
products = latest(products.filter(F.col("product_id").isNotNull()),"product_id")
valid = (F.col("order_date").isNotNull() & (F.col("quantity")>0) &
         F.col("total_amount").isNotNull() & ~F.isnan("total_amount") & (F.col("total_amount")>=0))
valid = F.coalesce(valid,F.lit(False))
missing_customer = orders.join(customers,"customer_id","left_anti").select("order_id")
missing_product = orders.join(products,"product_id","left_anti").select("order_id")
bad_keys = missing_customer.union(missing_product).distinct()
bad = (orders.filter(~valid).select("order_id").union(bad_keys).distinct())
write(orders.join(bad,"order_id","inner").unionByName(null_orders),"quarantine_orders")
clean = orders.join(bad,"order_id","left_anti")
write(clean,"silver_orders")
write(customers,"silver_customers")
write(products,"silver_products")

# COMMAND ----------
enriched = clean.join(products,"product_id").join(customers,"customer_id")
gold = enriched.withColumn("month",F.date_format("order_date","yyyy-MM")).groupBy("month","category","state").agg(
    F.countDistinct("order_id").alias("orders"),
    F.sum("quantity").alias("units"),
    F.round(F.sum("total_amount"),2).alias("sales"))
write(gold,"gold_monthly_sales")
assert clean.count() + bad.count() == orders.count(), "Order reconciliation failed"
display(gold.orderBy("month","category","state"))

