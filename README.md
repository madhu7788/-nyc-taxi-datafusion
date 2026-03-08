# NYC Taxi Data Analysis using Rust DataFusion

This project analyzes NYC TLC Yellow Taxi trip data for the year 2025 using Rust and Apache DataFusion.

Dataset:
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

The program loads all 2025 yellow taxi parquet files and performs aggregations using:

1. DataFusion DataFrame API
2. DataFusion SQL

Aggregations implemented:

Aggregation 1:
Trips and revenue by month
- trip_count
- total_revenue
- avg_fare

Aggregation 2:
Tip behavior by payment type
- trip_count
- avg_tip_amount
- tip_rate

Run the project with:

cargo run

Output is printed in the terminal.

Screenshot of output is included in the screenshot folder.