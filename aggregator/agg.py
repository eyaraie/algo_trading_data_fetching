import os, json, time, logging
from collections import defaultdict
from confluent_kafka import Consumer, Producer

BOOT = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
TOPIC_IN = os.getenv("TOPIC_IN", "klines-1m")
TOPIC_OUT = os.getenv("TOPIC_OUT", "klines-5m-closed")

logging.basicConfig(level=logging.INFO, format="[aggregator] %(message)s")
logging.info(f"{TOPIC_IN} → {TOPIC_OUT} on {BOOT}")

c = Consumer({
    "bootstrap.servers": BOOT,
    "group.id": "agg-5m",
    "auto.offset.reset": "latest",
})
p = Producer({"bootstrap.servers": BOOT})
c.subscribe([TOPIC_IN])

state = defaultdict(lambda: {"win": None, "bars": []})
def window_id(ts_ms: int) -> int: return ts_ms // 300_000

def emit_closed(pair, bars):
    if not bars: return
    bars = sorted(bars, key=lambda x: x["ts"])
    o = float(bars[0]["open"]); c_ = float(bars[-1]["close"])
    h = max(float(b["high"]) for b in bars)
    l = min(float(b["low"]) for b in bars)
    v = sum(float(b["volume"]) for b in bars)
    out = {"pair": pair, "ts_close": int(bars[-1]["ts"]),
           "open": o, "high": h, "low": l, "close": c_, "volume": v}
    p.produce(TOPIC_OUT, json.dumps(out).encode("utf-8"))
    logging.info(f"CLOSED {pair} ts_close={out['ts_close']} ohlc=({o:.2f},{h:.2f},{l:.2f},{c_:.2f}) v={v:.2f}")

try:
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            logging.error(f"kafka error: {msg.error()}")
            continue
        try:
            k = json.loads(msg.value())
            pair = k["pair"]; ts = int(k["ts"])
            wid = window_id(ts)
            st = state[pair]
            if st["win"] is None:
                st["win"] = wid
            if wid != st["win"]:
                emit_closed(pair, st["bars"])
                st["win"], st["bars"] = wid, []
            st["bars"].append(k)
        except Exception as e:
            logging.exception(f"process error: {e}")
finally:
    c.close(); p.flush(5)
