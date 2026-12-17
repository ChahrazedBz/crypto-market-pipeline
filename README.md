# Crypto market data pipeline

Builds 1-minute price bars from Binance aggregated trades, computes volatility and intraday
volume patterns, and compares Polars, Pandas and Spark on the same job.

## Run
    pip install -r requirements.txt
    python src/download.py --months 2025-01
    python src/convert.py
    python src/benchmark.py
    python src/analyze.py
    pytest -q

Spark needs Java. Google Colab already has it.

## Results
BTCUSDT and ETHUSDT, January 2025: **87,547,520 aggregated trades**.
Machine: Google Colab, 2 CPUs, 13.6 GB RAM. Median of 3 runs.

| Engine | Time | Peak memory | Same results |
|---|---|---|---|
| Polars 2.2.0 | 11.4 s | 0.40 GB | reference |
| Spark | 62.7 s | 1.27 GB | yes |
| Pandas | did not complete | - | - |

Spark time includes starting Spark. Memory is sampled, so it is approximate.

| Symbol | Trades | Buy share of volume | Mean daily volatility (annualised) |
|---|---|---|---|
| BTCUSDT | 50.9M | 48.9% | 52% |
| ETHUSDT | 36.6M | 48.9% | 67% |

![Daily volatility](results/volatility.png)
![Volume by hour](results/volume_by_hour.png)

