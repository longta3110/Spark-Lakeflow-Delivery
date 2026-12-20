# Databricks notebook source
spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA long_ta_delivery")
from datetime import date
dbutils.widgets.text("run_date","2026-12-01")
day = date.fromisoformat(dbutils.widgets.get("run_date")).isoformat()
from pyspark.sql import functions as F
folder = "/Volumes/workspace/long_ta_delivery/input"
def csv(path):
    return spark.read.options(header=True, mode="FAILFAST").csv(path)

def orders(day):
    df = csv(f"{folder}/deliveries/deliveries_{day}.csv")
    return (df.withColumn("batch_date", F.lit(day).cast("date"))
            .withColumn("order_amount", F.expr("try_cast(order_amount AS DECIMAL(18,2))"))
            .withColumn("courier_id", F.expr("nullif(trim(courier_id), '')"))
            .withColumn("order_ts", F.expr("try_cast(order_ts AS TIMESTAMP)"))
            .withColumn("delivered_ts", F.expr("try_cast(delivered_ts AS TIMESTAMP)")))

df = orders(day)
if df.isEmpty():
    raise ValueError("Empty delivery file")
r = csv(folder+"/restaurants.csv")
r.select("restaurant_id","cuisine")
if r.isEmpty() or r.filter("restaurant_id IS NULL").count() or r.groupBy("restaurant_id").count().filter("count > 1").count():
    raise ValueError("Check restaurant lookup keys")
r.write.format("delta").mode("overwrite").saveAsTable("restaurants")
writer = df.write.format("delta").mode("overwrite")
if spark.catalog.tableExists("deliveries_bronze"):
    writer = writer.option("replaceWhere", f"batch_date = DATE '{day}'")
writer.saveAsTable("deliveries_bronze")
print("Loaded",day,df.count())
