#!/usr/bin/env python3
"""Read Gate Futures BTC_USDT 1m candlestick data via aiohttp WebSocket into SQLite.

Default DB: db/btcusdt_1m.sqlite3

Tables:
- kline_updates: every realtime pushed kline update
- kline_final: one final row per candle, finalized by either Gate's window_closed
  flag or rollover compensation when the next candle starts before a close flag arrives.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import signal
import sqlite3
import time
from pathlib import Path
from typing import Any

import aiohttp

WS_URL = "wss://fx-ws.gateio.ws/v4/ws/usdt"
CHANNEL = "futures.candlesticks"
INTERVAL = "1m"
CONTRACT = "BTC_USDT"

SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;

CREATE TABLE IF NOT EXISTS kline_updates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    recv_time_ms INTEGER NOT NULL,
    kline_time INTEGER NOT NULL,
    interval TEXT NOT NULL,
    contract TEXT NOT NULL,
    name TEXT NOT NULL,
    open TEXT NOT NULL,
    high TEXT NOT NULL,
    low TEXT NOT NULL,
    close TEXT NOT NULL,
    volume TEXT,
    amount TEXT,
    window_closed INTEGER NOT NULL DEFAULT 0,
    raw_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_kline_updates_contract_time
ON kline_updates(contract, interval, kline_time);

CREATE INDEX IF NOT EXISTS idx_kline_updates_recv_time
ON kline_updates(recv_time_ms);

CREATE TABLE IF NOT EXISTS kline_final (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    recv_time_ms INTEGER NOT NULL,
    kline_time INTEGER NOT NULL,
    interval TEXT NOT NULL,
    contract TEXT NOT NULL,
    name TEXT NOT NULL,
    open TEXT NOT NULL,
    high TEXT NOT NULL,
    low TEXT NOT NULL,
    close TEXT NOT NULL,
    volume TEXT,
    amount TEXT,
    window_closed INTEGER NOT NULL DEFAULT 0,
    finalized_by TEXT NOT NULL CHECK(finalized_by IN ('window_closed', 'rollover_compensation')),
    raw_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    UNIQUE(contract, interval, kline_time)
);

CREATE INDEX IF NOT EXISTS idx_kline_final_contract_time
ON kline_final(contract, interval, kline_time);
"""


def now_ms() -> int:
    return int(time.time() * 1000)


def open_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA_SQL)
    return conn


def row_from_kline(item: dict[str, Any], recv_time_ms: int) -> dict[str, Any]:
    name = str(item.get("n") or f"{INTERVAL}_{CONTRACT}")
    return {
        "recv_time_ms": recv_time_ms,
        "kline_time": int(item["t"]),
        "interval": INTERVAL,
        "contract": CONTRACT,
        "name": name,
        "open": str(item.get("o")),
        "high": str(item.get("h")),
        "low": str(item.get("l")),
        "close": str(item.get("c")),
        "volume": None if item.get("v") is None else str(item.get("v")),
        "amount": None if item.get("a") is None else str(item.get("a")),
        "window_closed": 1 if item.get("w", False) else 0,
        "raw_json": json.dumps(item, ensure_ascii=False, separators=(",", ":")),
        "created_at_ms": now_ms(),
    }


def insert_update(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    conn.execute(
        """
        INSERT INTO kline_updates (
            recv_time_ms, kline_time, interval, contract, name,
            open, high, low, close, volume, amount, window_closed, raw_json, created_at_ms
        ) VALUES (
            :recv_time_ms, :kline_time, :interval, :contract, :name,
            :open, :high, :low, :close, :volume, :amount, :window_closed, :raw_json, :created_at_ms
        )
        """,
        row,
    )


def insert_final(conn: sqlite3.Connection, row: dict[str, Any], finalized_by: str) -> bool:
    payload = {**row, "finalized_by": finalized_by, "created_at_ms": now_ms()}
    cur = conn.execute(
        """
        INSERT OR IGNORE INTO kline_final (
            recv_time_ms, kline_time, interval, contract, name,
            open, high, low, close, volume, amount, window_closed,
            finalized_by, raw_json, created_at_ms
        ) VALUES (
            :recv_time_ms, :kline_time, :interval, :contract, :name,
            :open, :high, :low, :close, :volume, :amount, :window_closed,
            :finalized_by, :raw_json, :created_at_ms
        )
        """,
        payload,
    )
    return cur.rowcount > 0


async def subscribe(ws: aiohttp.ClientWebSocketResponse) -> None:
    payload = {
        "time": int(time.time()),
        "channel": CHANNEL,
        "event": "subscribe",
        "payload": [INTERVAL, CONTRACT],
    }
    await ws.send_str(json.dumps(payload, separators=(",", ":")))


async def run(db_path: Path, max_updates: int | None = None, seconds: float | None = None) -> None:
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
    current_t: int | None = None
    latest_by_t: dict[int, dict[str, Any]] = {}
    finalized: set[int] = set()

    conn = open_db(db_path)
    try:
        headers = {"X-Gate-Size-Decimal": "1"}
        async with aiohttp.ClientSession(headers=headers) as session:
            async with session.ws_connect(WS_URL, heartbeat=20) as ws:
                await subscribe(ws)
                print(f"Subscribed: {CHANNEL} {INTERVAL}_{CONTRACT}")
                print(f"Writing SQLite DB: {db_path}")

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

                        recv_time_ms = int(data.get("time_ms") or now_ms())
                        result = data.get("result") or []
                        if isinstance(result, dict):
                            result = [result]

                        for item in result:
                            row = row_from_kline(item, recv_time_ms)
                            t = row["kline_time"]

                            if current_t is not None and t != current_t and current_t not in finalized:
                                previous = latest_by_t[current_t]
                                if insert_final(conn, previous, "rollover_compensation"):
                                    finalized.add(current_t)
                                    finals += 1
                                    print(
                                        f"FINAL #{finals} {previous['name']} t={previous['kline_time']} "
                                        f"C={previous['close']} by=rollover_compensation"
                                    )

                            current_t = t
                            latest_by_t[t] = row

                            insert_update(conn, row)
                            updates += 1

                            if row["window_closed"] and t not in finalized:
                                if insert_final(conn, row, "window_closed"):
                                    finalized.add(t)
                                    finals += 1
                                    print(f"FINAL #{finals} {row['name']} t={t} C={row['close']} by=window_closed")

                            conn.commit()

                            print(
                                f"UPDATE #{updates} {row['name']} t={row['kline_time']} "
                                f"O={row['open']} H={row['high']} L={row['low']} C={row['close']} "
                                f"V={row['volume']} closed={bool(row['window_closed'])}"
                            )

                            if max_updates is not None and updates >= max_updates:
                                stop.set()
                                break

                    elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        raise RuntimeError(f"WebSocket closed/error: {msg.type} {ws.exception()}")
    finally:
        conn.commit()
        conn.close()

    print(f"Done. updates={updates}, finals={finals}")


def parse_args() -> argparse.Namespace:
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description="Read BTC_USDT 1m futures kline data into SQLite")
    parser.add_argument("--db", type=Path, default=root / "db" / "btcusdt_1m.sqlite3")
    parser.add_argument("--max-updates", type=int, default=None, help="stop after N update rows; useful for tests")
    parser.add_argument("--seconds", type=float, default=None, help="stop after N seconds")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    asyncio.run(run(args.db, args.max_updates, args.seconds))


if __name__ == "__main__":
    main()
