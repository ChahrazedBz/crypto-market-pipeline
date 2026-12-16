"""Step 1: download monthly aggregated trades from Binance and verify each file."""
import argparse, hashlib, urllib.request
from pathlib import Path

BASE = "https://data.binance.vision/data/spot/monthly/aggTrades"

def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()

def download(symbol, month, out_dir):
    name = f"{symbol}-aggTrades-{month}.zip"
    url = f"{BASE}/{symbol}/{name}"
    target = Path(out_dir) / name
    target.parent.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(url + ".CHECKSUM") as r:
        expected = r.read().decode().split()[0]
    if not (target.exists() and sha256(target) == expected):
        print("downloading", name)
        urllib.request.urlretrieve(url, target)
        if sha256(target) != expected:
            raise RuntimeError(f"checksum mismatch: {name}")
    print("ok", name)

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--symbols", nargs="+", default=["BTCUSDT", "ETHUSDT"])
    p.add_argument("--months", nargs="+", default=["2025-01", "2025-02", "2025-03"])
    p.add_argument("--out", default="data/raw")
    a = p.parse_args()
    for s in a.symbols:
        for m in a.months:
            download(s, m, a.out)
