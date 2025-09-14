import os, json, threading, logging, math
from typing import Dict, Any
import pandas as pd
from fastapi import FastAPI, HTTPException
from confluent_kafka import Consumer

BOOT = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
TOPIC = os.getenv("TOPIC_IN", "klines-5m-closed")

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("feature-api")

app = FastAPI(title="Feature API (MVP)")

buffers: Dict[str, pd.DataFrame] = {}
latest_feat: Dict[str, Dict[str, Any]] = {}
lock = threading.Lock()


def ema(s: pd.Series, span: int) -> pd.Series:
    return s.ewm(span=span, adjust=False).mean()


def rsi(s: pd.Series, period: int = 14) -> pd.Series:
    d = s.diff()
    up = d.clip(lower=0.0)
    dn = -d.clip(upper=0.0)
    roll_up = up.ewm(alpha=1 / period, adjust=False).mean()
    roll_dn = dn.ewm(alpha=1 / period, adjust=False).mean().replace(0, 1e-10)
    rs = roll_up / roll_dn
    return 100 - (100 / (1 + rs))


def _jsonify(obj):
    """Recursively convert NaN/Inf -> None so JSON is happy."""
    if isinstance(obj, float):
        if math.isnan(obj) or math.isinf(obj):
            return None
        return obj
    if isinstance(obj, dict):
        return {k: _jsonify(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_jsonify(v) for v in obj]
    return obj


def consume_loop():
    c = Consumer({"bootstrap.servers": BOOT, "group.id": "feature-api", "auto.offset.reset": "latest"})
    c.subscribe([TOPIC])
    log.info(f"[feature-api] consuming {TOPIC} from {BOOT}")
    try:
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.error(f"Kafka error: {msg.error()}")
                continue
            try:
                v = json.loads(msg.value())
                pair = v["pair"]                    # e.g., BTC_USDT
                ts = int(v["ts_close"])
                close = float(v["close"])

                with lock:
                    df = buffers.get(pair)
                    if df is None:
                        df = pd.DataFrame({
                            "ts": pd.Series(dtype="int64"),
                            "close": pd.Series(dtype="float64"),
                        })

                    # safe append
                    newrow = pd.DataFrame({"ts": [ts], "close": [close]})
                    df = pd.concat([df, newrow], ignore_index=True)
                    df = df.tail(300).reset_index(drop=True)

                    # compute features
                    df["ema50"] = ema(df["close"], 50)
                    df["ema200"] = ema(df["close"], 200)
                    df["rsi14"] = rsi(df["close"], 14)
                    buffers[pair] = df

                    last = df.iloc[-1]
                    # convert NaN -> None for storage
                    def safe_float(x):
                        try:
                            xf = float(x)
                            return None if math.isnan(xf) or math.isinf(xf) else xf
                        except Exception:
                            return None

                    latest_feat[pair] = {
                        "ts": int(last["ts"]),
                        "ema50": safe_float(last["ema50"]),
                        "ema200": safe_float(last["ema200"]),
                        "rsi14": safe_float(last["rsi14"]),
                    }

                log.info(f"[ingest] pair={pair} ts={ts} close={close:.4f}")

            except Exception as e:
                log.exception(f"process error: {e}")
    finally:
        try:
            c.close()
        except Exception:
            pass


t = threading.Thread(target=consume_loop, daemon=True)
t.start()


@app.get("/")
def status():
    with lock:
        # Return JSON-safe snapshot
        return _jsonify({
            "pairs": list(latest_feat.keys()),
            "latest": latest_feat,
        })


@app.get("/features/{pair}/{ts}")
def get_features(pair: str, ts: int):
    key = pair.replace("/", "_")
    with lock:
        f = latest_feat.get(key)
    # Not ready if missing, too old, or any required feature is None
    if (not f) or (f["ts"] < ts) or (f.get("ema200") is None) or (f.get("rsi14") is None):
        raise HTTPException(404, detail="feature not ready")
    return f
