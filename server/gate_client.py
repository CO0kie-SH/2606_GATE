from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

import aiohttp

from .jsonrpc import make_event_id, notification, now_ms

GateRpcHandler = Callable[[dict[str, Any]], Awaitable[None]]


class GateKlineClient:
    """One Gate WebSocket client for one contract/interval.

    This class intentionally does not touch SQLite. It only talks to Gate and emits
    JSON-RPC notifications to the server layer.
    """

    def __init__(
        self,
        on_rpc: GateRpcHandler,
        *,
        contract: str,
        interval: str,
        ws_url: str = "wss://fx-ws.gateio.ws/v4/ws/usdt",
        logger: logging.Logger | None = None,
    ):
        self.on_rpc = on_rpc
        self.contract = contract.upper().strip()
        self.interval = interval.strip()
        self.stream_key = f"{self.contract}_{self.interval}"
        self.ws_url = ws_url
        self.channel = "futures.candlesticks"
        self.connected = False
        self.last_error: str | None = None
        self.updates = 0
        self._stop = asyncio.Event()
        self.log = logger or logging.getLogger(__name__)

    def stop(self) -> None:
        self._stop.set()

    def status(self) -> dict[str, Any]:
        return {
            "stream_key": self.stream_key,
            "connected": self.connected,
            "contract": self.contract,
            "interval": self.interval,
            "updates": self.updates,
            "last_error": self.last_error,
        }

    async def emit_status(self, extra: dict[str, Any] | None = None) -> None:
        payload = {**self.status(), **(extra or {})}
        await self.on_rpc(notification("gate.status", payload))

    async def run_forever(self) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            try:
                await self._run_once()
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.connected = False
                self.last_error = repr(exc)
                self.log.exception("Gate client error stream=%s", self.stream_key)
                await self.emit_status()
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    async def _run_once(self) -> None:
        headers = {"X-Gate-Size-Decimal": "1"}
        self.log.info("Gate WS connecting stream=%s url=%s", self.stream_key, self.ws_url)
        async with aiohttp.ClientSession(headers=headers) as session:
            async with session.ws_connect(self.ws_url, heartbeat=20) as ws:
                self.connected = True
                self.last_error = None
                await self._subscribe(ws)
                await self.emit_status({"state": "connected"})
                self.log.info("Gate WS connected stream=%s", self.stream_key)

                while not self._stop.is_set():
                    msg = await ws.receive(timeout=35)
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        await self._handle_text(msg.data)
                    elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        raise RuntimeError(f"Gate WebSocket closed/error: {msg.type} {ws.exception()}")

    async def _subscribe(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        payload = {
            "time": int(time.time()),
            "channel": self.channel,
            "event": "subscribe",
            "payload": [self.interval, self.contract],
        }
        await ws.send_str(json.dumps(payload, separators=(",", ":")))
        self.log.info("Gate WS subscribe stream=%s payload=%s", self.stream_key, payload)

    async def _handle_text(self, text: str) -> None:
        data = json.loads(text)
        if data.get("event") == "subscribe":
            await self.emit_status({"subscribe": data.get("result")})
            return
        if data.get("channel") != self.channel or data.get("event") != "update":
            return

        recv_time_ms = int(data.get("time_ms") or now_ms())
        result = data.get("result") or []
        if isinstance(result, dict):
            result = [result]

        for item in result:
            event_id = make_event_id(f"gate_{self.stream_key}")
            self.updates += 1
            rpc = notification(
                "gate.kline.update",
                {
                    "stream_key": self.stream_key,
                    "contract": self.contract,
                    "interval": self.interval,
                    "recv_time_ms": recv_time_ms,
                    "item": item,
                    "gate_message": data,
                },
                event_id=event_id,
            )
            await self.on_rpc(rpc)
