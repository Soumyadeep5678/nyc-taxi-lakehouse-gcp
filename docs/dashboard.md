# Building the Looker Studio dashboard

The dashboard reads only the small aggregate tables, so it stays fast and cheap.

1. Open [Looker Studio](https://lookerstudio.google.com) and create a blank report.
2. **Add data → BigQuery →** your project → `nyc_taxi_analytics` → `agg_daily_borough`.
3. Add a second data source for `agg_hourly_demand`, and a third for
   `nyc_taxi_raw.quality_reports`.

## Suggested charts

| Chart | Source | Settings |
| --- | --- | --- |
| Scorecards: trips, revenue, average fare | `agg_daily_borough` | metrics `trips` (sum), `revenue_usd` (sum), `avg_fare_usd` (average) |
| Daily trips over time | `agg_daily_borough` | time series, dimension `pickup_date`, metric `trips`, breakdown `pickup_borough` |
| Revenue by borough | `agg_daily_borough` | bar chart, dimension `pickup_borough`, metric `revenue_usd` |
| Demand heatmap | `agg_hourly_demand` | pivot table, rows `pickup_hour`, columns `day_of_week`, metric `avg_trips_per_day`, heatmap colouring |
| Data quality by month | `quality_reports` | table: `year_month`, `input_rows`, `duplicates_removed`, `rejected_rows`, `reject_rate`, `passed` |

Add a **date range control** bound to `pickup_date`. Because `fct_trips` is partitioned by
day, any ad hoc query with a date filter reads only the days it needs.

Take a screenshot, save it as `docs/dashboard.png`, link the report from the README, and
share it as "anyone with the link can view".
