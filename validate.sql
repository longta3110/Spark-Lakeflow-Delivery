USE CATALOG workspace;
USE SCHEMA long_ta_delivery;

WITH b AS (
  SELECT batch_date, count(*) AS total FROM deliveries_bronze GROUP BY batch_date
), s AS (
  SELECT batch_date, count(*) AS kept FROM deliveries_silver GROUP BY batch_date
)
SELECT batch_date, total, coalesce(kept,0) AS kept,
       total - coalesce(kept,0) AS dropped,
       round(100.0 * (total - coalesce(kept,0)) / total, 2) AS drop_pct
FROM b LEFT JOIN s USING (batch_date) ORDER BY batch_date;

SELECT batch_date, count(*) AS cuisines, sum(orders) AS orders, sum(revenue) AS revenue
FROM daily_report GROUP BY batch_date;

-- Run after the first rejected batch.
SELECT * FROM quality_alerts ORDER BY recorded_at DESC;
