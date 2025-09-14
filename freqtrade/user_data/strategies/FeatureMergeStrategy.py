from freqtrade.strategy import IStrategy
from pandas import DataFrame
import requests

FEATURE_API = "http://feature-api:8000/features"

class FeatureMergeStrategy(IStrategy):
    timeframe = "5m"
    process_only_new_candles = True
    startup_candle_count = 400

    def populate_indicators(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        pair = metadata["pair"].replace("/", "_")
        if len(dataframe) == 0:
            return dataframe
        ts = int(dataframe["date"].iloc[-1].timestamp() * 1000)
        try:
            r = requests.get(f"{FEATURE_API}/{pair}/{ts}", timeout=0.5)
            if r.ok:
                f = r.json()
                dataframe.loc[dataframe.index[-1], "ema200_ext"] = f.get("ema200")
                dataframe.loc[dataframe.index[-1], "rsi14_ext"] = f.get("rsi14")
        except Exception:
            pass
        return dataframe

    def populate_buy_trend(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        dataframe["buy"] = 0
        dataframe.loc[
            (dataframe["ema200_ext"].fillna(method="ffill") < dataframe["close"]) &
            (dataframe["rsi14_ext"].fillna(0) > 55),
            "buy"
        ] = 1
        return dataframe

    def populate_sell_trend(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        dataframe["sell"] = 0
        dataframe.loc[
            (dataframe["ema200_ext"].fillna(method="ffill") > dataframe["close"]) |
            (dataframe["rsi14_ext"].fillna(100) < 45),
            "sell"
        ] = 1
        return dataframe
