from __future__ import annotations

import asyncio
import logging
from typing import Any

from .gate_client import GateKlineClient
from .jsonrpc import make_event_id, notification
from .storage import KlineStore, make_stream_key


class StreamState:
    def __init__(self) -> None:
        self.current_t: int | None = None
        self.latest_by_t: dict[int, dict[str, Any]] = {}
        self.finalized: set[int] = set()
        self.finals = 0


class StreamManager:
    """Owns Gate clients and handles server-side persistence/finalization."""

    def __init__(self, store: KlineStore, broadcast_rpc, logger: logging.Logger | None = None):
        self.store = store
        self.broadcast_rpc = broadcast_rpc
        self.log = logger or logging.getLogger(__name__)
        self.clients: dict[str, GateKlineClient] = {}
        self.tasks: dict[str, asyncio.Task] = {}
        self.states: dict[str, StreamState] = {}

    def statuses(self) -> dict[str, Any]:
        return {key: client.status() | {"finals": self.states.get(key, StreamState()).finals} for key, client in self.clients.items()}

    async def start_stream(self, contract: str, interval: str) -> dict[str, Any]:
        stream = self.store.add_stream(contract, interval)
        key = stream["stream_key"]
        if key in self.clients:
            await self.broadcast_rpc(notification("stream.status", {"stream": stream, "state": "already_running"}))
            return {**stream, "state": "already_running"}

        self.states[key] = StreamState()
        client = GateKlineClient(self.handle_gate_rpc, contract=stream["contract"], interval=stream["interval"], logger=self.log)
        self.clients[key] = client
        self.tasks[key] = asyncio.create_task(client.run_forever())
        self.log.info("Stream started key=%s", key)
        await self.broadcast_rpc(notification("stream.status", {"stream": stream, "state": "started"}))
        return {**stream, "state": "started"}

    async def stop_all(self) -> None:
        for client in self.clients.values():
            client.stop()
        for task in self.tasks.values():
            task.cancel()
        for key, task in list(self.tasks.items()):
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                self.log.exception("Stream task stopped with error key=%s", key)

    async def start_existing_or_default(self) -> None:
        streams = self.store.list_streams()
        if not streams:
            streams = [self.store.add_stream("BTC_USDT", "15m")]
        for stream in streams:
            if stream.get("enabled"):
                await self.start_stream(stream["contract"], stream["interval"])

    async def handle_gate_rpc(self, rpc: dict[str, Any]) -> None:
        """Receive JSON-RPC from Gate client, persist in server, broadcast to frontend."""
        method = rpc.get("method")
        params = rpc.get("params") or {}
        if method == "gate.kline.update":
            await self._handle_kline_update(rpc, params)
            return
        if method == "gate.status":
            await self.broadcast_rpc(rpc)
            return
        await self.broadcast_rpc(rpc)

    async def _handle_kline_update(self, rpc: dict[str, Any], params: dict[str, Any]) -> None:
        stream_key = params["stream_key"]
        contract = params["contract"]
        interval = params["interval"]
        item = params["item"]
        recv_time_ms = int(params["recv_time_ms"])
        event_id = rpc["event_id"]
        state = self.states.setdefault(stream_key, StreamState())

        row = self.store.normalize_gate_item(
            item=item,
            event_id=event_id,
            recv_time_ms=recv_time_ms,
            interval=interval,
            contract=contract,
            raw_json=params.get("gate_message") or item,
        )
        t = row["kline_time"]

        if state.current_t is not None and t != state.current_t and state.current_t not in state.finalized:
            previous = state.latest_by_t[state.current_t]
            final_event_id = make_event_id(f"final_{stream_key}")
            if self.store.insert_final(previous, "rollover_compensation", final_event_id):
                state.finalized.add(state.current_t)
                state.finals += 1
                await self.broadcast_rpc(
                    notification(
                        "kline.final",
                        {**previous, "finalized_by": "rollover_compensation", "source_event_id": previous["event_id"]},
                        event_id=final_event_id,
                    )
                )
                self.log.info("Finalized by rollover stream=%s t=%s event_id=%s", stream_key, state.current_t, final_event_id)

        state.current_t = t
        state.latest_by_t[t] = row
        inserted = self.store.insert_update(row)
        if inserted:
            await self.broadcast_rpc(notification("kline.update", row, event_id=event_id))

        if row["window_closed"] and t not in state.finalized:
            final_event_id = make_event_id(f"final_{stream_key}")
            if self.store.insert_final(row, "window_closed", final_event_id):
                state.finalized.add(t)
                state.finals += 1
                await self.broadcast_rpc(
                    notification(
                        "kline.final",
                        {**row, "finalized_by": "window_closed", "source_event_id": row["event_id"]},
                        event_id=final_event_id,
                    )
                )
                self.log.info("Finalized by window_closed stream=%s t=%s event_id=%s", stream_key, t, final_event_id)
