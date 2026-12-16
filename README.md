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
Add your own table and chart here after running on real data.

Built with the help of an AI assistant.
