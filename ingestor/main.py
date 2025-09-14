import os, time, json, random, logging
from confluent_kafka import Producer

BOOT = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
TOPIC_OUT = os.getenv("TOPIC_OUT", "klines-1m")
PAIRS = [p.strip() for p in os.getenv("PAIRS", "BTC_USDT,ETH_USDT,ADA_USDT").split(",")]

logging.basicConfig(level=logging.INFO, format="[ingestor] %(message)s")
p = Producer({"bootstrap.servers": BOOT})

# simple synthetic price stream
state = {pair: 30000.0 + random.uniform(-50, 50) for pair in PAIRS}
logging.info(f"boot={BOOT} topic={TOPIC_OUT} pairs={PAIRS}")

def tick(pair, ts_ms):
    # random walk
    base = state[pair] + random.uniform(-5, 5)
    o = base + random.uniform(-2, 2)
    h = o + abs(random.uniform(0, 8))
    l = o - abs(random.uniform(0, 8))
    c = o + random.uniform(-3, 3)
    v = abs(random.gauss(50, 20))
    state[pair] = c
    return {"ts": ts_ms, "open": o, "high": h, "low": l, "close": c, "volume": v, "pair": pair}

# MVP speed-up: 1s == 1m
while True:
    ts_ms = int(time.time() * 1000 // 60_000 * 60_000)  # minute-aligned
    for pair in PAIRS:
        msg = tick(pair, ts_ms)
        p.produce(TOPIC_OUT, json.dumps(msg).encode("utf-8"))
        logging.info(f"produced {pair} ts={msg['ts']} close={msg['close']:.2f}")
    p.flush(0)
    time.sleep(1)
