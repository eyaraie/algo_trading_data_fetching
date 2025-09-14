from freqtrade.strategy import IStrategy
from pandas import DataFrame
import requests
import logging
import math

FEATURE_API = "http://feature-api:8000/features"

# Use a named logger so it's easy to grep in docker logs
logger = logging.getLogger("freqtrade.strategy.featuremerge")


def _fmt(x, n=4):
    """Safe float formatting for logs."""
    try:
        if x is None or (isinstance(x, float) and math.isnan(x)):
            return "nan"
        return f"{float(x):.{n}f}"
    except Exception:
        return str(x)


class FeatureMergeStrategy(IStrategy):
    """
    v3 interface (enter/exit). Pulls EMA200/RSI14 from Feature API and trades long only.
    Includes detailed INFO logs for each step.
    """
    INTERFACE_VERSION = 3

    timeframe = "5m"
    process_only_new_candles = True
    startup_candle_count = 400

    can_short = False
    use_exit_signal = True
    exit_profit_only = False
    ignore_buying_expired_candle_after = 5

    # Safety defaults (tune later if you want)
    minimal_roi = {"0": 0.10}
    stoploss = -0.10

    # -----------------------------
    # Indicators + Feature fetch
    # -----------------------------
    def populate_indicators(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        if dataframe.empty:
            return dataframe

        # Last candle context
        last_idx = dataframe.index[-1]
        last_dt = dataframe["date"].iloc[-1]
        close = float(dataframe["close"].iloc[-1])
        pair_ccxt = metadata["pair"]
        pair_key = pair_ccxt.replace("/", "_")
        ts_ms = int(last_dt.timestamp() * 1000)

        # Log that we received this pair/candle
        logger.info(f"[tick] pair={pair_ccxt} ts={ts_ms} dt={last_dt} close={_fmt(close)}")

        # Get features from the Feature API
        try:
            r = requests.get(f"{FEATURE_API}/{pair_key}/{ts_ms}", timeout=0.7)
            if r.ok:
                f = r.json()
                ema200 = f.get("ema200")
                rsi14 = f.get("rsi14")
                dataframe.loc[last_idx, "ema200_ext"] = ema200
                dataframe.loc[last_idx, "rsi14_ext"] = rsi14
                logger.info(
                    f"[features] pair={pair_ccxt} ts_feat={f.get('ts')} "
                    f"ema200={_fmt(ema200)} rsi14={_fmt(rsi14,2)}"
                )
            else:
                # Not ready yet (returns 404 in our Feature API when the 5m isn’t closed)
                logger.info(f"[features] pair={pair_ccxt} miss status={r.status_code} ts_req={ts_ms}")
        except Exception as e:
            logger.info(f"[features] pair={pair_ccxt} fetch error: {e}")

        return dataframe

    # -----------------------------
    # Entry / Exit signals (v3)
    # -----------------------------
    def populate_entry_trend(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        dataframe["enter_long"] = 0
        if dataframe.empty:
            return dataframe

        # Use last values (ffill to avoid NaN gaps)
        ema = float(dataframe["ema200_ext"].ffill().iloc[-1]) if "ema200_ext" in dataframe else float("nan")
        rsi = float(dataframe["rsi14_ext"].ffill().iloc[-1]) if "rsi14_ext" in dataframe else float("nan")
        close = float(dataframe["close"].iloc[-1])

        above_ema = close > ema
        rsi_ok = rsi > 55
        cond = above_ema and rsi_ok

        dataframe.loc[dataframe.index[-1], "enter_long"] = 1 if cond else 0

        # Log the decision
        logger.info(
            "[signal.enter] pair=%s buy=%s "
            "close=%s ema200=%s rsi14=%s "
            "(close>ema=%s & rsi>55=%s)",
            metadata["pair"],
            "YES" if cond else "no",
            _fmt(close), _fmt(ema), _fmt(rsi, 2),
            above_ema, rsi_ok
        )

        return dataframe

    def populate_exit_trend(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        dataframe["exit_long"] = 0
        if dataframe.empty:
            return dataframe

        ema = float(dataframe["ema200_ext"].ffill().iloc[-1]) if "ema200_ext" in dataframe else float("nan")
        rsi = float(dataframe["rsi14_ext"].ffill().iloc[-1]) if "rsi14_ext" in dataframe else float("nan")
        close = float(dataframe["close"].iloc[-1])

        below_ema = close < ema
        rsi_low = rsi < 45
        cond = below_ema or rsi_low

        dataframe.loc[dataframe.index[-1], "exit_long"] = 1 if cond else 0

        # Log the decision
        logger.info(
            "[signal.exit]  pair=%s exit=%s "
            "close=%s ema200=%s rsi14=%s "
            "(close<ema=%s | rsi<45=%s)",
            metadata["pair"],
            "YES" if cond else "no",
            _fmt(close), _fmt(ema), _fmt(rsi, 2),
            below_ema, rsi_low
        )

        return dataframe
