from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any

SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;

CREATE TABLE IF NOT EXISTS streams (
    stream_key TEXT PRIMARY KEY,
    contract TEXT NOT NULL,
    interval TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS kline_updates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    recv_time_ms INTEGER NOT NULL,
    kline_time INTEGER NOT NULL,
    interval TEXT NOT NULL,
    contract TEXT NOT NULL,
    stream_key TEXT NOT NULL,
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

CREATE INDEX IF NOT EXISTS idx_kline_updates_stream_time
ON kline_updates(stream_key, kline_time);

CREATE INDEX IF NOT EXISTS idx_kline_updates_recv_time
ON kline_updates(recv_time_ms);

CREATE TABLE IF NOT EXISTS kline_final (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    source_event_id TEXT,
    recv_time_ms INTEGER NOT NULL,
    kline_time INTEGER NOT NULL,
    interval TEXT NOT NULL,
    contract TEXT NOT NULL,
    stream_key TEXT NOT NULL,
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
    UNIQUE(stream_key, kline_time)
);

CREATE INDEX IF NOT EXISTS idx_kline_final_stream_time
ON kline_final(stream_key, kline_time);
"""


def now_ms() -> int:
    return int(time.time() * 1000)


def make_stream_key(contract: str, interval: str) -> str:
    return f"{contract.upper()}_{interval}"


def open_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA_SQL)
    return conn


def row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    return None if row is None else dict(row)


class KlineStore:
    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.conn = open_db(db_path)

    def close(self) -> None:
        self.conn.commit()
        self.conn.close()

    def add_stream(self, contract: str, interval: str) -> dict[str, Any]:
        contract = contract.upper().strip()
        interval = interval.strip()
        stream_key = make_stream_key(contract, interval)
        self.conn.execute(
            """
            INSERT INTO streams(stream_key, contract, interval, enabled, created_at_ms)
            VALUES (?, ?, ?, 1, ?)
            ON CONFLICT(stream_key) DO UPDATE SET enabled = 1
            """,
            (stream_key, contract, interval, now_ms()),
        )
        self.conn.commit()
        return {"stream_key": stream_key, "contract": contract, "interval": interval, "enabled": 1}

    def list_streams(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT stream_key, contract, interval, enabled, created_at_ms FROM streams ORDER BY created_at_ms ASC"
        ).fetchall()
        return [dict(row) for row in rows]

    def insert_update(self, row: dict[str, Any]) -> bool:
        cur = self.conn.execute(
            """
            INSERT OR IGNORE INTO kline_updates (
                event_id, recv_time_ms, kline_time, interval, contract, stream_key, name,
                open, high, low, close, volume, amount, window_closed, raw_json, created_at_ms
            ) VALUES (
                :event_id, :recv_time_ms, :kline_time, :interval, :contract, :stream_key, :name,
                :open, :high, :low, :close, :volume, :amount, :window_closed, :raw_json, :created_at_ms
            )
            """,
            row,
        )
        self.conn.commit()
        return cur.rowcount > 0

    def insert_final(self, row: dict[str, Any], finalized_by: str, final_event_id: str) -> bool:
        payload = {
            **row,
            "event_id": final_event_id,
            "source_event_id": row.get("event_id"),
            "finalized_by": finalized_by,
            "created_at_ms": now_ms(),
        }
        cur = self.conn.execute(
            """
            INSERT OR IGNORE INTO kline_final (
                event_id, source_event_id, recv_time_ms, kline_time, interval, contract, stream_key, name,
                open, high, low, close, volume, amount, window_closed,
                finalized_by, raw_json, created_at_ms
            ) VALUES (
                :event_id, :source_event_id, :recv_time_ms, :kline_time, :interval, :contract, :stream_key, :name,
                :open, :high, :low, :close, :volume, :amount, :window_closed,
                :finalized_by, :raw_json, :created_at_ms
            )
            """,
            payload,
        )
        self.conn.commit()
        return cur.rowcount > 0

    def recent_final(self, limit: int = 60, contract: str = "BTC_USDT", interval: str = "15m") -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 500))
        stream_key = make_stream_key(contract, interval)
        rows = self.conn.execute(
            """
            SELECT event_id, source_event_id, recv_time_ms, kline_time, interval, contract, stream_key, name,
                   open, high, low, close, volume, amount, window_closed, finalized_by, created_at_ms
            FROM kline_final
            WHERE stream_key = ?
            ORDER BY kline_time DESC
            LIMIT ?
            """,
            (stream_key, limit),
        ).fetchall()
        return [dict(row) for row in reversed(rows)]

    def latest_update(self, contract: str = "BTC_USDT", interval: str = "15m") -> dict[str, Any] | None:
        stream_key = make_stream_key(contract, interval)
        row = self.conn.execute(
            """
            SELECT event_id, recv_time_ms, kline_time, interval, contract, stream_key, name,
                   open, high, low, close, volume, amount, window_closed, created_at_ms
            FROM kline_updates
            WHERE stream_key = ?
            ORDER BY id DESC
            LIMIT 1
            """,
            (stream_key,),
        ).fetchone()
        return row_to_dict(row)

    def counts(self) -> dict[str, int]:
        return {
            "streams": self.conn.execute("SELECT COUNT(*) FROM streams WHERE enabled=1").fetchone()[0],
            "updates": self.conn.execute("SELECT COUNT(*) FROM kline_updates").fetchone()[0],
            "finals": self.conn.execute("SELECT COUNT(*) FROM kline_final").fetchone()[0],
        }

    @staticmethod
    def normalize_gate_item(
        *,
        item: dict[str, Any],
        event_id: str,
        recv_time_ms: int,
        interval: str,
        contract: str,
        raw_json: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        contract = contract.upper()
        stream_key = make_stream_key(contract, interval)
        return {
            "event_id": event_id,
            "recv_time_ms": recv_time_ms,
            "kline_time": int(item["t"]),
            "interval": interval,
            "contract": contract,
            "stream_key": stream_key,
            "name": str(item.get("n") or f"{interval}_{contract}"),
            "open": str(item.get("o")),
            "high": str(item.get("h")),
            "low": str(item.get("l")),
            "close": str(item.get("c")),
            "volume": None if item.get("v") is None else str(item.get("v")),
            "amount": None if item.get("a") is None else str(item.get("a")),
            "window_closed": 1 if item.get("w", False) else 0,
            "raw_json": json.dumps(raw_json or item, ensure_ascii=False, separators=(",", ":")),
            "created_at_ms": now_ms(),
        }
