# Databricks notebook source
spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA long_ta_delivery")
from datetime import date
dbutils.widgets.text("run_date","2026-12-01")
day = date.fromisoformat(dbutils.widgets.get("run_date")).isoformat()

def count_day(table):
    return spark.table(table).filter(f"batch_date = DATE '{day}'").count()
n = count_day("deliveries_bronze")
k = count_day("deliveries_silver")
if not 0 <= k <= n or n == 0:
    raise ValueError(f"Unexpected counts: {n}, {k}")
dropped = n-k
status = "PASS" if 20*dropped < n else "FAIL"
for key, value in dict(quality_status=status, total=n, dropped=dropped).items():
    dbutils.jobs.taskValues.set(key=key, value=value)
print(day, n, k, dropped, f"{dropped/n:.2%}", status)
