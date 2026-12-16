"""Step 4: time each engine in its own process, track memory, check they agree."""
import argparse, json, statistics, subprocess, sys, time
from pathlib import Path
import numpy as np
import pandas as pd
import psutil

def worker(engine, pattern, out):
    from engines import ENGINES
    start = time.perf_counter()
    bars = ENGINES[engine](pattern)
    seconds = time.perf_counter() - start
    bars.to_parquet(out, index=False)
    print("SECONDS", seconds)

def run_once(engine, pattern, out):
    cmd = [sys.executable, __file__, "--worker", engine, "--data", pattern, "--out", str(out)]
    log = Path(out).with_suffix(".log")
    peak = 0
    with open(log, "w") as f:
        proc = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT)
        parent = psutil.Process(proc.pid)
        while proc.poll() is None:
            total = 0
            try:
                # include child processes: Spark runs inside a separate Java process
                for p in [parent, *parent.children(recursive=True)]:
                    total += p.memory_info().rss
            except psutil.NoSuchProcess:
                pass
            peak = max(peak, total)
            time.sleep(0.05)
    lines = [l for l in log.read_text().splitlines() if l.startswith("SECONDS")]
    if proc.returncode != 0 or not lines:
        return None
    return float(lines[-1].split()[1]), peak / 1e9

def same(a, b):
    if len(a) != len(b) or not (a[["symbol", "minute"]].values == b[["symbol", "minute"]].values).all():
        return False
    cols = ["open", "high", "low", "close", "volume", "buy_volume", "vwap", "trades"]
    return all(np.allclose(a[c], b[c], rtol=1e-9, atol=1e-6) for c in cols)

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data/parquet/*.parquet")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--worker")
    p.add_argument("--out", default="results")
    a = p.parse_args()
    if a.worker:
        return worker(a.worker, a.data, a.out)

    out = Path(a.out); out.mkdir(exist_ok=True)
    import polars as pl
    rows = pl.scan_parquet(a.data).select(pl.len()).collect().item()
    report = {"rows": rows, "cpus": psutil.cpu_count(), "ram_gb": round(psutil.virtual_memory().total / 1e9, 1), "engines": {}}
    reference = None
    for engine in ["polars", "pandas", "spark"]:
        target = out / f"bars_{engine}.parquet"
        results = []
        for _ in range(a.runs):
            r = run_once(engine, a.data, target)
            if r is None:
                break
            results.append(r)
        if len(results) < a.runs:
            report["engines"][engine] = {"status": f"failed, see results/bars_{engine}.log"}
            continue
        bars = pd.read_parquet(target)
        if reference is None:
            reference = bars
        report["engines"][engine] = {
            "status": "ok",
            "median_seconds": round(statistics.median(r[0] for r in results), 2),
            "peak_memory_gb": round(max(r[1] for r in results), 2),
            "matches_first_engine": same(reference, bars),
        }
    (out / "benchmark.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))

if __name__ == "__main__":
    main()
