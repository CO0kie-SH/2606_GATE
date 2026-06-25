#!/usr/bin/env python3
"""Read Gate Futures BTC_USDT 1m candlestick data via aiohttp WebSocket.

Writes two CSV files by default:
- db/btcusdt_1m_updates.csv: every pushed realtime kline update
- db/btcusdt_1m_final.csv: one final row per 1m candle

Final rows are produced in two ways:
1. window_closed=True from Gate, the preferred confirmed close.
2. rollover_compensation when a new minute starts but the previous minute never received
   window_closed=True. Gate's docs note the close flag can occasionally be missing.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import signal
import time
from pathlib import Path
from typing import Any

import aiohttp

WS_URL = "wss://fx-ws.gateio.ws/v4/ws/usdt"
CHANNEL = "futures.candlesticks"
INTERVAL = "1m"
CONTRACT = "BTC_USDT"

UPDATE_FIELDS = [
    "recv_time_ms",
    "kline_time",
    "name",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
    "window_closed",
]
FINAL_FIELDS = UPDATE_FIELDS + ["finalized_by"]


def ensure_csv(path: Path, fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists() or path.stat().st_size == 0:
        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fields)
            writer.writeheader()


def row_from_kline(item: dict[str, Any], recv_time_ms: int) -> dict[str, Any]:
    return {
        "recv_time_ms": recv_time_ms,
        "kline_time": item.get("t"),
        "name": item.get("n"),
        "open": item.get("o"),
        "high": item.get("h"),
        "low": item.get("l"),
        "close": item.get("c"),
        "volume": item.get("v"),
        "amount": item.get("a"),
        "window_closed": bool(item.get("w", False)),
    }


def final_row(row: dict[str, Any], finalized_by: str) -> dict[str, Any]:
    return {**row, "finalized_by": finalized_by}


async def subscribe(ws: aiohttp.ClientWebSocketResponse) -> None:
    payload = {
        "time": int(time.time()),
        "channel": CHANNEL,
        "event": "subscribe",
        "payload": [INTERVAL, CONTRACT],
    }
    await ws.send_str(json.dumps(payload, separators=(",", ":")))


async def run(
    updates_output: Path,
    final_output: Path,
    max_updates: int | None = None,
    seconds: float | None = None,
) -> None:
    ensure_csv(updates_output, UPDATE_FIELDS)
    ensure_csv(final_output, FINAL_FIELDS)

    stop = asyncio.Event()
    started = time.monotonic()

    def request_stop() -> None:
        stop.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, request_stop)
        except NotImplementedError:
            pass

    updates = 0
    finals = 0
    current_t: str | None = None
    latest_by_t: dict[str, dict[str, Any]] = {}
    finalized: set[str] = set()

    headers = {"X-Gate-Size-Decimal": "1"}
    async with aiohttp.ClientSession(headers=headers) as session:
        async with session.ws_connect(WS_URL, heartbeat=20) as ws:
            await subscribe(ws)
            print(f"Subscribed: {CHANNEL} {INTERVAL}_{CONTRACT}")
            print(f"Writing realtime updates CSV: {updates_output}")
            print(f"Writing final candles CSV:   {final_output}")

            with updates_output.open("a", newline="", encoding="utf-8") as updates_f, final_output.open(
                "a", newline="", encoding="utf-8"
            ) as final_f:
                updates_writer = csv.DictWriter(updates_f, fieldnames=UPDATE_FIELDS)
                final_writer = csv.DictWriter(final_f, fieldnames=FINAL_FIELDS)

                while not stop.is_set():
                    if seconds is not None and time.monotonic() - started >= seconds:
                        break

                    timeout = 30.0
                    if seconds is not None:
                        timeout = max(0.1, min(timeout, seconds - (time.monotonic() - started)))

                    try:
                        msg = await ws.receive(timeout=timeout)
                    except asyncio.TimeoutError:
                        continue

                    if msg.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(msg.data)
                        if data.get("event") == "subscribe":
                            print("Subscribe response:", data.get("result"))
                            continue
                        if data.get("channel") != CHANNEL or data.get("event") != "update":
                            continue

                        recv_time_ms = int(data.get("time_ms") or time.time() * 1000)
                        result = data.get("result") or []
                        if isinstance(result, dict):
                            result = [result]

                        for item in result:
                            row = row_from_kline(item, recv_time_ms)
                            t = str(row["kline_time"])

                            # If a new candle arrives before the previous candle received
                            # window_closed=True, finalize the previous candle using its last
                            # observed realtime update.
                            if current_t is not None and t != current_t and current_t not in finalized:
                                previous = latest_by_t[current_t]
                                final_writer.writerow(final_row(previous, "rollover_compensation"))
                                final_f.flush()
                                finalized.add(current_t)
                                finals += 1
                                print(
                                    f"FINAL #{finals} {previous['name']} t={previous['kline_time']} "
                                    f"C={previous['close']} by=rollover_compensation"
                                )

                            current_t = t
                            latest_by_t[t] = row

                            updates_writer.writerow(row)
                            updates_f.flush()
                            updates += 1

                            if row["window_closed"] and t not in finalized:
                                final_writer.writerow(final_row(row, "window_closed"))
                                final_f.flush()
                                finalized.add(t)
                                finals += 1
                                print(f"FINAL #{finals} {row['name']} t={t} C={row['close']} by=window_closed")

                            print(
                                f"UPDATE #{updates} {row['name']} t={row['kline_time']} "
                                f"O={row['open']} H={row['high']} L={row['low']} C={row['close']} "
                                f"V={row['volume']} closed={row['window_closed']}"
                            )

                            if max_updates is not None and updates >= max_updates:
                                stop.set()
                                break

                    elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        raise RuntimeError(f"WebSocket closed/error: {msg.type} {ws.exception()}")

    print(f"Done. updates={updates}, finals={finals}")


def parse_args() -> argparse.Namespace:
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description="Read BTC_USDT 1m futures kline data into CSV")
    parser.add_argument(
        "--updates-output",
        "--output",
        dest="updates_output",
        type=Path,
        default=root / "db" / "btcusdt_1m_updates.csv",
        help="CSV for every realtime kline update",
    )
    parser.add_argument(
        "--final-output",
        type=Path,
        default=root / "db" / "btcusdt_1m_final.csv",
        help="CSV for final 1m candles only",
    )
    parser.add_argument("--max-updates", type=int, default=None, help="stop after N update rows; useful for tests")
    parser.add_argument("--seconds", type=float, default=None, help="stop after N seconds")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    asyncio.run(run(args.updates_output, args.final_output, args.max_updates, args.seconds))


if __name__ == "__main__":
    main()
