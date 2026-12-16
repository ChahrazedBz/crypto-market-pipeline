"""Step 5: returns, volatility and intraday patterns, with charts."""
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

def minute_returns(bars):
    """Log return between consecutive minutes of the same symbol."""
    bars = bars.sort_values(["symbol", "minute"]).copy()
    prev_close = bars.groupby("symbol")["close"].shift()
    consecutive = bars.groupby("symbol")["minute"].diff() == 1
    bars["ret"] = np.where(consecutive, np.log(bars["close"] / prev_close), np.nan)
    bars["time"] = pd.to_datetime(bars["minute"] * 60, unit="s")
    return bars

def daily_volatility(bars):
    """Annualised realised volatility. Crypto trades 24/7, so 365 days."""
    g = bars.assign(sq=bars["ret"] ** 2).groupby(["symbol", bars["time"].dt.date.rename("day")])["sq"]
    return (np.sqrt(g.sum(min_count=1) * 365)).rename("volatility").reset_index()

def main(results="results"):
    out = Path(results)
    bars = minute_returns(pd.read_parquet(out / "bars_polars.parquet"))
    vol = daily_volatility(bars)
    vol.to_csv(out / "daily_volatility.csv", index=False)

    fig, ax = plt.subplots(figsize=(10, 4))
    for symbol, g in vol.groupby("symbol"):
        ax.plot(pd.to_datetime(g["day"]), g["volatility"] * 100, label=symbol)
    ax.set(title="Daily realised volatility (annualised)", ylabel="%")
    ax.legend(); fig.autofmt_xdate(); fig.tight_layout()
    fig.savefig(out / "volatility.png", dpi=150)

    hourly = bars.groupby(["symbol", bars["time"].dt.hour.rename("hour")])["volume"].mean().unstack(0)
    axes = hourly.plot.bar(subplots=True, figsize=(10, 6), legend=False)
    axes[0].figure.suptitle("Average volume per minute, by hour (UTC)")
    axes[0].figure.tight_layout()
    axes[0].figure.savefig(out / "volume_by_hour.png", dpi=150)

    summary = bars.groupby("symbol").agg(minutes=("minute", "size"), trades=("trades", "sum"),
                                         volume=("volume", "sum"), buy_volume=("buy_volume", "sum"))
    summary["buy_share"] = summary["buy_volume"] / summary["volume"]
    summary["mean_daily_volatility"] = vol.groupby("symbol")["volatility"].mean()
    summary.to_csv(out / "summary.csv")
    print(summary.to_string())

if __name__ == "__main__":
    main()
