import sys
from pathlib import Path
import numpy as np
import polars as pl
sys.path.insert(0, str(Path(__file__).parents[1] / "src"))
from analyze import minute_returns
from convert import clean
from engines import pandas_bars, polars_bars

def trades():
    return pl.DataFrame({"agg_id": [2, 1, 3], "ts": [5_000_000, 1_000_000, 65_000_000],
                         "price": [12.0, 10.0, 11.0], "qty": [1.0, 3.0, 2.0],
                         "is_buyer_maker": [True, False, False], "symbol": ["X"] * 3})

def test_bars_by_hand(tmp_path):
    f = tmp_path / "t.parquet"; trades().write_parquet(f)
    for engine in (polars_bars, pandas_bars):
        first = engine(str(f)).iloc[0]
        assert (first["open"], first["close"], first["high"], first["low"]) == (10, 12, 12, 10)
        assert first["volume"] == 4 and first["buy_volume"] == 3 and first["vwap"] == 10.5

def test_clean_converts_milliseconds_and_drops_bad_rows():
    raw = pl.LazyFrame({"agg_id": [1, 2], "price": [10.0, 0.0], "qty": [1.0, 1.0],
                        "ts": [1_700_000_000_000] * 2, "is_buyer_maker": ["True", "False"]})
    out = clean(raw).collect()
    assert out.height == 1 and out["ts"][0] == 1_700_000_000_000_000 and out["is_buyer_maker"][0]

def test_no_return_across_a_gap():
    import pandas as pd
    bars = pd.DataFrame({"symbol": ["X"] * 3, "minute": [1, 2, 5], "close": [10.0, 11.0, 12.0]})
    r = minute_returns(bars)["ret"].tolist()
    assert np.isnan(r[0]) and np.isclose(r[1], np.log(1.1)) and np.isnan(r[2])
