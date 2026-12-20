# Databricks notebook source
spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA long_ta_delivery")
from datetime import date
dbutils.widgets.text("run_date","2026-12-01")
day = date.fromisoformat(dbutils.widgets.get("run_date")).isoformat()

condition = f"batch_date = DATE '{day}'"
report = spark.table("deliveries_gold").filter(condition)
if report.isEmpty():
    raise ValueError("Missing gold results")
writer = report.write.format("delta").mode("overwrite")
if spark.catalog.tableExists("daily_report"):
    writer = writer.option("replaceWhere",condition)
writer.saveAsTable("daily_report")
display(report)
