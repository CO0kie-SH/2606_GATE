from __future__ import annotations

import argparse
import asyncio
import json
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

from aiohttp import WSMsgType, web

from . import jsonrpc
from .storage import KlineStore
from .stream_manager import StreamManager

ROOT = Path(__file__).resolve().parents[1]
STATIC_DIR = ROOT / "static"
DEFAULT_DB = ROOT / "db" / "market.sqlite3"
DEFAULT_LOG_DIR = ROOT / "log"


def setup_logging(log_dir: Path) -> logging.Logger:
    log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("gate_dashboard")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s")
    file_handler = RotatingFileHandler(log_dir / "server.log", maxBytes=5_000_000, backupCount=5, encoding="utf-8")
    file_handler.setFormatter(fmt)
    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(fmt)
    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)
    logging.getLogger("aiohttp.access").addHandler(file_handler)
    logging.getLogger("aiohttp.access").setLevel(logging.INFO)
    return logger


async def send_json(ws: web.WebSocketResponse, payload: dict[str, Any]) -> None:
    await ws.send_str(json.dumps(payload, ensure_ascii=False))


async def broadcast_rpc(app: web.Application, payload: dict[str, Any]) -> None:
    message = json.dumps(payload, ensure_ascii=False)
    app["logger"].info("broadcast method=%s event_id=%s clients=%s", payload.get("method"), payload.get("event_id"), len(app["clients"]))
    dead = []
    for ws in list(app["clients"]):
        if ws.closed:
            dead.append(ws)
            continue
        try:
            await ws.send_str(message)
        except Exception:
            dead.append(ws)
    for ws in dead:
        app["clients"].discard(ws)


async def index(_: web.Request) -> web.FileResponse:
    return web.FileResponse(STATIC_DIR / "index.html")


async def control(_: web.Request) -> web.FileResponse:
    return web.FileResponse(STATIC_DIR / "control.html")


async def api_recent(request: web.Request) -> web.Response:
    limit = int(request.query.get("limit", "60"))
    contract = request.query.get("contract", "BTC_USDT")
    interval = request.query.get("interval", "15m")
    store: KlineStore = request.app["store"]
    return web.json_response({"event_id": jsonrpc.make_event_id("http_recent"), "items": store.recent_final(limit, contract, interval)})


async def api_latest(request: web.Request) -> web.Response:
    contract = request.query.get("contract", "BTC_USDT")
    interval = request.query.get("interval", "15m")
    store: KlineStore = request.app["store"]
    return web.json_response({"event_id": jsonrpc.make_event_id("http_latest"), "item": store.latest_update(contract, interval)})


async def api_status(request: web.Request) -> web.Response:
    manager: StreamManager = request.app["manager"]
    store: KlineStore = request.app["store"]
    return web.json_response(
        {
            "event_id": jsonrpc.make_event_id("http_status"),
            "streams": store.list_streams(),
            "stream_status": manager.statuses(),
            "counts": store.counts(),
            "clients": len(request.app["clients"]),
        }
    )


async def handle_rpc(request: web.Request, req: dict[str, Any]) -> dict[str, Any]:
    rpc_id = req.get("id")
    method = req.get("method")
    params = req.get("params") or {}
    store: KlineStore = request.app["store"]
    manager: StreamManager = request.app["manager"]

    if req.get("jsonrpc") != "2.0":
        return jsonrpc.error(rpc_id, -32600, "Invalid JSON-RPC version")
    if method == "stream.add":
        contract = str(params.get("contract", "")).upper().strip()
        interval = str(params.get("interval", "")).strip()
        if not contract or not interval:
            return jsonrpc.error(rpc_id, -32602, "contract and interval are required")
        result = await manager.start_stream(contract, interval)
        return jsonrpc.result(rpc_id, result)
    if method == "stream.list":
        return jsonrpc.result(rpc_id, {"streams": store.list_streams(), "status": manager.statuses()})
    if method == "kline.recent":
        return jsonrpc.result(
            rpc_id,
            store.recent_final(
                limit=int(params.get("limit", 60)),
                contract=str(params.get("contract", "BTC_USDT")),
                interval=str(params.get("interval", "15m")),
            ),
        )
    if method == "kline.latest":
        return jsonrpc.result(
            rpc_id,
            store.latest_update(
                contract=str(params.get("contract", "BTC_USDT")),
                interval=str(params.get("interval", "15m")),
            ),
        )
    if method == "server.status":
        return jsonrpc.result(
            rpc_id,
            {
                "streams": store.list_streams(),
                "stream_status": manager.statuses(),
                "counts": store.counts(),
                "clients": len(request.app["clients"]),
            },
        )
    return jsonrpc.error(rpc_id, -32601, f"Method not found: {method}")


async def ws_handler(request: web.Request) -> web.WebSocketResponse:
    ws = web.WebSocketResponse(heartbeat=20)
    await ws.prepare(request)
    request.app["clients"].add(ws)
    request.app["logger"].info("frontend ws connected clients=%s", len(request.app["clients"]))

    store: KlineStore = request.app["store"]
    manager: StreamManager = request.app["manager"]
    await send_json(
        ws,
        jsonrpc.notification(
            "server.hello",
            {
                "streams": store.list_streams(),
                "stream_status": manager.statuses(),
                "counts": store.counts(),
                "latest": store.latest_update(),
                "recent": store.recent_final(limit=60),
            },
        ),
    )

    async for msg in ws:
        if msg.type == WSMsgType.TEXT:
            req: dict[str, Any] | None = None
            try:
                req = json.loads(msg.data)
                payload = await handle_rpc(request, req)
            except json.JSONDecodeError:
                payload = jsonrpc.error(None, -32700, "Parse error")
            except Exception as exc:
                request.app["logger"].exception("ws rpc error")
                payload = jsonrpc.error(req.get("id") if isinstance(req, dict) else None, -32603, repr(exc))
            await send_json(ws, payload)
        elif msg.type == WSMsgType.ERROR:
            break

    request.app["clients"].discard(ws)
    request.app["logger"].info("frontend ws disconnected clients=%s", len(request.app["clients"]))
    return ws


async def start_background(app: web.Application) -> None:
    app["logger"] = setup_logging(app["log_dir"])
    app["logger"].info("server starting db=%s log_dir=%s", app["db_path"], app["log_dir"])
    store = KlineStore(app["db_path"])
    app["store"] = store

    async def broadcaster(payload: dict[str, Any]) -> None:
        await broadcast_rpc(app, payload)

    manager = StreamManager(store, broadcaster, app["logger"])
    app["manager"] = manager
    await manager.start_existing_or_default()


async def cleanup_background(app: web.Application) -> None:
    app["logger"].info("server cleanup starting")
    await app["manager"].stop_all()
    app["store"].close()
    app["logger"].info("server cleanup done")


def create_app(db_path: Path = DEFAULT_DB, log_dir: Path = DEFAULT_LOG_DIR) -> web.Application:
    app = web.Application()
    app["db_path"] = db_path
    app["log_dir"] = log_dir
    app["clients"] = set()
    app.router.add_get("/", index)
    app.router.add_get("/control", control)
    app.router.add_get("/api/kline/recent", api_recent)
    app.router.add_get("/api/kline/latest", api_latest)
    app.router.add_get("/api/status", api_status)
    app.router.add_get("/ws", ws_handler)
    app.router.add_static("/static/", STATIC_DIR, show_index=False)
    app.on_startup.append(start_background)
    app.on_cleanup.append(cleanup_background)
    return app


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Gate Futures multi-stream aiohttp dashboard server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8088)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--log-dir", type=Path, default=DEFAULT_LOG_DIR)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    web.run_app(create_app(args.db, args.log_dir), host=args.host, port=args.port)


if __name__ == "__main__":
    main()
