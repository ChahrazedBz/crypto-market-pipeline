"""Step 3: the same 1-minute aggregation written with Polars, Pandas and Spark."""
import glob

MINUTE_US = 60_000_000
OUT = ["symbol", "minute", "open", "high", "low", "close", "volume", "buy_volume", "vwap", "trades"]

def polars_bars(pattern):
    import polars as pl
    return (
        pl.scan_parquet(pattern)
        .with_columns(
            minute=pl.col("ts") // MINUTE_US,
            notional=pl.col("price") * pl.col("qty"),
            buy_qty=pl.when(pl.col("is_buyer_maker")).then(0.0).otherwise(pl.col("qty")),
        )
        .group_by("symbol", "minute")
        .agg(
            open=pl.col("price").sort_by("agg_id").first(),
            high=pl.col("price").max(),
            low=pl.col("price").min(),
            close=pl.col("price").sort_by("agg_id").last(),
            volume=pl.col("qty").sum(),
            buy_volume=pl.col("buy_qty").sum(),
            notional=pl.col("notional").sum(),
            trades=pl.len(),
        )
        .with_columns(vwap=pl.col("notional") / pl.col("volume"))
        .select(OUT)
        .sort("symbol", "minute")
        .collect(engine="streaming")
        .to_pandas()
    )

def pandas_bars(pattern):
    import pandas as pd
    df = pd.concat([pd.read_parquet(f) for f in sorted(glob.glob(pattern))], ignore_index=True)
    df["minute"] = df["ts"] // MINUTE_US
    df["notional"] = df["price"] * df["qty"]
    df["buy_qty"] = df["qty"].where(~df["is_buyer_maker"], 0.0)
    df = df.sort_values(["symbol", "agg_id"])
    out = df.groupby(["symbol", "minute"], as_index=False).agg(
        open=("price", "first"), high=("price", "max"), low=("price", "min"),
        close=("price", "last"), volume=("qty", "sum"), buy_volume=("buy_qty", "sum"),
        notional=("notional", "sum"), trades=("price", "size"),
    )
    out["vwap"] = out["notional"] / out["volume"]
    return out[OUT]

def spark_bars(pattern):
    from pyspark.sql import SparkSession, functions as F
    spark = (SparkSession.builder.master("local[*]").appName("bars")
             .config("spark.driver.memory", "4g")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    df = spark.read.parquet(*sorted(glob.glob(pattern)))
    out = (
        df.withColumn("minute", F.expr(f"ts div {MINUTE_US}"))
        .groupBy("symbol", "minute")
        .agg(
            F.min_by("price", "agg_id").alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", "agg_id").alias("close"),
            F.sum("qty").alias("volume"),
            F.sum(F.when(F.col("is_buyer_maker"), 0.0).otherwise(F.col("qty"))).alias("buy_volume"),
            F.sum(F.col("price") * F.col("qty")).alias("notional"),
            F.count("*").alias("trades"),
        )
        .withColumn("vwap", F.col("notional") / F.col("volume"))
        .select(OUT).orderBy("symbol", "minute").toPandas()
    )
    spark.stop()
    return out

ENGINES = {"polars": polars_bars, "pandas": pandas_bars, "spark": spark_bars}
