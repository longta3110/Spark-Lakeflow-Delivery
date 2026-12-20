# Databricks notebook source
spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA long_ta_delivery")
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

print(csv(folder+"/restaurants.csv").columns)
for i in range(1,8):
    d = f"2026-12-{i:02d}"
    df = orders(d)
    if i == 1:
        print(df.columns)
    n, kept = df.selectExpr("count(*)", "count_if(order_amount > 0 AND courier_id IS NOT NULL)").first()
    if not n:
        raise ValueError(d)
    print(d, n, n-kept, f"{(n-kept)/n:.2%}", "PASS" if (n-kept)*20 < n else "FAIL")
