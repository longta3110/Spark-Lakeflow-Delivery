CREATE OR REFRESH MATERIALIZED VIEW deliveries_silver (
  CONSTRAINT valid_amount EXPECT (order_amount > 0 AND order_amount IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT assigned EXPECT (courier_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_time EXPECT (status = 'cancelled' OR (order_ts IS NOT NULL AND delivered_ts IS NOT NULL AND delivered_ts >= order_ts))
) AS SELECT * FROM workspace.long_ta_delivery.deliveries_bronze;

CREATE OR REFRESH MATERIALIZED VIEW deliveries_gold AS
SELECT s.batch_date, coalesce(r.cuisine, 'Unknown') AS cuisine,
       count(*) AS orders, sum(s.order_amount) AS revenue
FROM deliveries_silver s LEFT JOIN workspace.long_ta_delivery.restaurants r
ON s.restaurant_id = r.restaurant_id
WHERE s.status = 'delivered'
GROUP BY s.batch_date, coalesce(r.cuisine, 'Unknown');
