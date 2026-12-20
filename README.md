# Food delivery ELT with Databricks Lakeflow

Long Ta · Spark Day 4

One parameterized job loads a day of delivery orders, computes revenue by cuisine and publishes the report only when fewer than 5% of orders are rejected.

## Test runs

| run_date | Bronze | Silver | Dropped | Drop rate | Outcome |
|---|---:|---:|---:|---:|---|
| 2026-12-01 | 1,484 | 1,477 | 7 | 0.47% | PASS · 8 cuisines, $89,078.25 revenue |
| 2026-12-05 | 1,464 | 1,350 | 114 | 7.79% | FAIL · alert written, publication skipped |

```mermaid
flowchart LR
  A[load_bronze] --> B[transform_pipeline] --> C[quality_check] --> D{quality_gate}
  D -->|True| E[publish_report]
  D -->|False| F[raise_alert]
```

## Run in Databricks

1. In a dedicated workspace schema, execute the following SQL.

```sql
CREATE SCHEMA IF NOT EXISTS workspace.long_ta_delivery;
CREATE VOLUME IF NOT EXISTS workspace.long_ta_delivery.input;
```

2. Use the course delivery dataset, supplied separately. Put `restaurants.csv` in `/Volumes/workspace/long_ta_delivery/input/` and the seven files named `deliveries_YYYY-MM-DD.csv` in its `deliveries/` subdirectory. [preview.py](preview.py) optionally profiles all seven days.
3. Import the Python notebooks. Create a triggered serverless pipeline named `Long_Ta_Delivery_Transform` with [transform.sql](transform.sql) as its source and `workspace.long_ta_delivery` as the default location.
4. Create one job named `Long_Ta_Delivery_Job` with the dependencies above. Use the identically named notebooks for the four notebook tasks. Point `transform_pipeline` at the triggered pipeline. Set the job parameter `run_date` to `2026-12-01` and pass it to the notebooks. For the If/else task compare `{{tasks.quality_check.values.quality_status}}` with `PASS` using `==`. Set retries to zero and disable serverless auto-optimization on the alert task.
5. Run the full job for each date above, one at a time. Check [validate.sql](validate.sql) after both runs. The second job fails intentionally after logging the alert.

[databricks.yml](databricks.yml) is an optional configuration template. The demonstrated job was built in the UI. The bundle has not been deployed or tested separately.

## How the checks work

- [load_bronze.py](load_bronze.py) refreshes the restaurant lookup and replaces only the selected delivery date on reruns.
- Silver drops nonpositive or missing amounts and missing courier IDs. Timing violations generate warnings. Cancelled orders may lack a delivery time. Gold joins silver with restaurants and sums delivered order amounts, excluding tips.
- [quality_check.py](quality_check.py) compares bronze and silver counts for the selected date. Each rejected row counts once. Exactly 5% fails.
- [publish_report.py](publish_report.py) replaces the approved date in `daily_report`. Gold can still contain rejected dates.
- [raise_alert.py](raise_alert.py) appends to `quality_alerts` before raising an exception. The observed failed run made two attempts and wrote two alerts. Each attempt can append another record, including manual reruns.
