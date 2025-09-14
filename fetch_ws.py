#!/usr/bin/env python3
# hl_print_trades.py
# Subscribe to Hyperliquid trades and print them in a pretty, aligned format.

import asyncio
import json
import signal
from datetime import datetime, timezone

import websockets

MAINNET_WS = "wss://api.hyperliquid.xyz/ws"
TESTNET_WS = "wss://api.hyperliquid-testnet.xyz/ws"

HEADER = "TIME (UTC)                   COIN  SIDE   PRICE            SIZE          TID"
SEPARATOR = "-" * len(HEADER)

def iso_ms(ts_ms: int) -> str:
    # e.g. 2025-09-14T12:34:56.789Z
    return (
        datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
        .strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    )

def pretty_line(t: dict, fallback_coin: str) -> str:
    coin = (t.get("coin") or t.get("symbol") or fallback_coin)
    side = t.get("side") or "?"
    px = t.get("px") or t.get("p") or t.get("price")
    sz = t.get("sz") or t.get("size") or t.get("q")
    ts = t.get("time") or t.get("ts") or t.get("timestamp")
    tid = t.get("tid") or ""

    # Defensive parsing
    try:
        ts_i = int(ts)
        px_f = float(px)
        sz_f = float(sz)
    except Exception:
        # If unexpected payload, just dump it
        return json.dumps(t, ensure_ascii=False)

    # Align columns nicely
    # coin: 4, side: 4, price: 14 with thousands separators & up to 4 dp, size: 12 up to 8 dp
    return (
        f"{iso_ms(ts_i):<26} "
        f"{(coin or ''):<4}  "
        f"{side:<4}  "
        f"{px_f:>14,.4f}  "
        f"{sz_f:>12,.8f}  "
        f"{tid}"
    )

async def run(coin: str, use_testnet: bool):
    url = TESTNET_WS if use_testnet else MAINNET_WS

    stop = asyncio.Event()
    def _stop(*_): stop.set()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _stop)
        except NotImplementedError:
            pass

    sub = {"method": "subscribe", "subscription": {"type": "trades", "coin": coin}}

    print(f"Connecting to {url} …")
    async with websockets.connect(url, max_size=10_000_000, ping_interval=20, ping_timeout=20) as ws:
        print(f"Subscribing to trades for {coin} …")
        await ws.send(json.dumps(sub))

        header_printed = False

        while not stop.is_set():
            raw_msg = await ws.recv()
            if isinstance(raw_msg, bytes):
                raw_msg = raw_msg.decode("utf-8", "ignore")

            try:
                msg = json.loads(raw_msg)
            except Exception:
                print(raw_msg)
                continue

            ch = msg.get("channel") or msg.get("type") or ""
            if ch == "subscriptionResponse":
                # Print a neat header once we know we’re subscribed
                if not header_printed:
                    print(HEADER)
                    print(SEPARATOR)
                    header_printed = True
                continue

            payload = msg.get("data")
            if payload is None:
                payload = [msg]
            elif not isinstance(payload, list):
                payload = [payload]

            for t in payload:
                # Respect coin filter if present
                c = t.get("coin") or t.get("symbol") or coin
                if c != coin:
                    continue
                print(pretty_line(t, coin))

def parse_args():
    import argparse
    p = argparse.ArgumentParser(description="Pretty-print Hyperliquid trades.")
    p.add_argument("--coin", required=True, help="e.g. BTC, ETH, SOL")
    p.add_argument("--testnet", action="store_true", help="Use testnet WS")
    return p.parse_args()

if __name__ == "__main__":
    args = parse_args()
    try:
        asyncio.run(run(args.coin.upper(), args.testnet))
    except KeyboardInterrupt:
        pass
