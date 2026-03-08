use anyhow::{Context, Result};
use datafusion::functions_aggregate::expr_fn::{avg, count, sum};
use datafusion::prelude::*;
use std::fs;

#[tokio::main]
async fn main() -> Result<()> {
    let data_dir = "data";
    let table_name = "trips";

    // 1) Collect ONLY 2025 parquet files (prevents accidentally reading 2024/old files)
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(data_dir).with_context(|| format!("Cannot read folder: {data_dir}"))? {
        let path = entry?.path();

        if path.extension().and_then(|x| x.to_str()) == Some("parquet") {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");

            // Only include NYC TLC 2025 yellow taxi files
            if name.starts_with("yellow_tripdata_2025-") {
                files.push(path.to_string_lossy().to_string());
            }
        }
    }

    if files.is_empty() {
        anyhow::bail!(
            "No 2025 parquet files found in .\\{}.\nExpected: yellow_tripdata_2025-01.parquet ... yellow_tripdata_2025-12.parquet",
            data_dir
        );
    }

    files.sort();
    println!("Found {} parquet files for 2025.", files.len());

    // 2) Load into DataFusion
    let ctx = SessionContext::new();

    let df = ctx
        .read_parquet(files, ParquetReadOptions::default())
        .await
        .context("Failed to read parquet files")?;

    // Register df as a SQL table
    ctx.register_table(table_name, df.clone().into_view())
        .context("Failed to register table")?;

    // Helpful filter to ensure ONLY 2025 rows are included
    // (In case a file contains weird dates)
    let df_2025 = df.clone().filter(
        col("tpep_pickup_datetime")
            .gt_eq(lit("2025-01-01"))
            .and(col("tpep_pickup_datetime").lt(lit("2026-01-01"))),
    )?;

    // =========================
    // Aggregation 1 (DataFrame)
    // =========================
    println!("Aggregation 1 : Trips and revenue by month - DataFrame API");


    let pickup_month =
        date_trunc(lit("month"), col("tpep_pickup_datetime")).alias("pickup_month");

    let agg1_df = df_2025
        .clone()
        .aggregate(
            vec![pickup_month],
            vec![
                count(lit(1)).alias("trip_count"),
                sum(col("total_amount")).alias("total_revenue"),
                avg(col("fare_amount")).alias("avg_fare"),
            ],
        )?
        .sort(vec![col("pickup_month").sort(true, true)])?;

    let b1 = agg1_df.collect().await?;
    datafusion::arrow::util::pretty::print_batches(&b1)?;

    // =================
    // Aggregation 1 SQL
    // =================
    println!("Aggregation 1 : Trips and revenue by month- SQL");
    

    let agg1_sql = format!(
        r#"
        SELECT
          date_trunc('month', tpep_pickup_datetime) AS pickup_month,
          COUNT(*) AS trip_count,
          SUM(total_amount) AS total_revenue,
          AVG(fare_amount) AS avg_fare
        FROM {table}
        WHERE tpep_pickup_datetime >= TIMESTAMP '2025-01-01 00:00:00'
          AND tpep_pickup_datetime <  TIMESTAMP '2026-01-01 00:00:00'
        GROUP BY 1
        ORDER BY 1 ASC
        "#,
        table = table_name
    );

    let b1s = ctx.sql(&agg1_sql).await?.collect().await?;
    datafusion::arrow::util::pretty::print_batches(&b1s)?;

    // =========================
    // Aggregation 2 (DataFrame)
    // =========================
    println!("Aggregation 2 : Tip behavior by payment type- DataFrame API");
    

    // Step 1: aggregate sums + averages first
    let agg2_base = df_2025
        .clone()
        .aggregate(
            vec![col("payment_type")],
            vec![
                count(lit(1)).alias("trip_count"),
                avg(col("tip_amount")).alias("avg_tip_amount"),
                sum(col("tip_amount")).alias("sum_tip_amount"),
                sum(col("total_amount")).alias("sum_total_amount"),
            ],
        )?;

    // Step 2: compute tip_rate = sum_tip_amount / sum_total_amount
    let agg2_df = agg2_base
        .select(vec![
            col("payment_type"),
            col("trip_count"),
            col("avg_tip_amount"),
            (col("sum_tip_amount") / col("sum_total_amount")).alias("tip_rate"),
        ])?
        .sort(vec![col("trip_count").sort(false, true)])?;

    let b2 = agg2_df.collect().await?;
    datafusion::arrow::util::pretty::print_batches(&b2)?;

    // =================
    // Aggregation 2 SQL
    // =================
   
    println!("Aggregation 2 : Tip behavior by payment type - SQL");
  

    let agg2_sql = format!(
        r#"
        SELECT
          payment_type,
          COUNT(*) AS trip_count,
          AVG(tip_amount) AS avg_tip_amount,
          (SUM(tip_amount) / SUM(total_amount)) AS tip_rate
        FROM {table}
        WHERE tpep_pickup_datetime >= TIMESTAMP '2025-01-01 00:00:00'
          AND tpep_pickup_datetime <  TIMESTAMP '2026-01-01 00:00:00'
        GROUP BY 1
        ORDER BY trip_count DESC
        "#,
        table = table_name
    );

    let b2s = ctx.sql(&agg2_sql).await?.collect().await?;
    datafusion::arrow::util::pretty::print_batches(&b2s)?;

    println!("\n All aggregations completed successfully.");
    Ok(())
}