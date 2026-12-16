"""Generate FAKE trades in Binance format, only to test that the code runs."""
import argparse, io, zipfile
from pathlib import Path
import numpy as np
import pandas as pd

def make(symbol, month, rows, out, seed):
    rng = np.random.default_rng(seed)
    start = int(pd.Timestamp(month + "-01").timestamp() * 1_000_000)
    ts = start + np.sort(rng.integers(0, 3 * 86_400 * 1_000_000, rows))
    price = 100 * np.exp(np.cumsum(rng.normal(0, 0.0001, rows)))
    ids = np.arange(rows)
    df = pd.DataFrame({"a": ids, "p": price.round(4), "q": rng.exponential(0.1, rows).round(6) + 1e-6,
                       "f": ids, "l": ids, "t": ts, "m": rng.random(rows) < 0.5, "M": True})
    Path(out).mkdir(parents=True, exist_ok=True)
    buf = io.StringIO(); df.to_csv(buf, header=False, index=False)
    name = f"{symbol}-aggTrades-{month}"
    with zipfile.ZipFile(Path(out) / f"{name}.zip", "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(name + ".csv", buf.getvalue())

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=200_000)
    p.add_argument("--out", default="data/sample_raw")
    a = p.parse_args()
    for i, s in enumerate(["FAKEAAA", "FAKEBBB"]):
        make(s, "2025-01", a.rows, a.out, i)
