# Databricks notebook source
spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA long_ta_delivery")
from datetime import date
dbutils.widgets.text("run_date","2026-12-01")
day = date.fromisoformat(dbutils.widgets.get("run_date")).isoformat()

def metric(key):
    return int(dbutils.jobs.taskValues.get(taskKey="quality_check", key=key))
n, dropped = metric("total"), metric("dropped")
spark.sql(f'''CREATE TABLE IF NOT EXISTS quality_alerts
(batch_date DATE, total BIGINT, dropped BIGINT, drop_share DOUBLE, recorded_at TIMESTAMP) USING DELTA''')
spark.sql(f"INSERT INTO quality_alerts SELECT DATE '{day}', {n}, {dropped}, {dropped}/{n}, current_timestamp()")
raise RuntimeError(f"{day}: {dropped}/{n} dropped ({dropped/n:.2%}). Alert saved.")
