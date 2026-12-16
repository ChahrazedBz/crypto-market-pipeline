"""Step 2: clean the CSV files and store them as compressed Parquet."""
import argparse, shutil, tempfile, zipfile
from pathlib import Path
import polars as pl

COLUMNS = ["agg_id", "price", "qty", "first_id", "last_id", "ts", "is_buyer_maker", "best_match"]
TYPES = [pl.Int64, pl.Float64, pl.Float64, pl.Int64, pl.Int64, pl.Int64, pl.String, pl.String]

def clean(lf):
    return (
        lf.with_columns(
            # files before 2025 use milliseconds, later ones microseconds
            ts=pl.when(pl.col("ts") < 100_000_000_000_000).then(pl.col("ts") * 1000).otherwise(pl.col("ts")),
            is_buyer_maker=pl.col("is_buyer_maker").str.to_lowercase() == "true",
        )
        .filter((pl.col("price") > 0) & (pl.col("qty") > 0))
        .select("agg_id", "ts", "price", "qty", "is_buyer_maker")
    )

def convert(zip_path, out_dir):
    symbol, month = zip_path.stem.split("-aggTrades-")
    target = Path(out_dir) / f"{symbol}_{month}.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp, zipfile.ZipFile(zip_path) as z:
        csv = Path(tmp) / "trades.csv"
        with z.open(z.namelist()[0]) as src, open(csv, "wb") as dst:
            shutil.copyfileobj(src, dst)
        lf = pl.scan_csv(csv, has_header=False, schema=dict(zip(COLUMNS, TYPES)))
        clean(lf).unique("agg_id").sort("agg_id").with_columns(symbol=pl.lit(symbol)).sink_parquet(target)
    print("wrote", target)

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--raw", default="data/raw")
    p.add_argument("--out", default="data/parquet")
    a = p.parse_args()
    for z in sorted(Path(a.raw).glob("*.zip")):
        convert(z, a.out)
