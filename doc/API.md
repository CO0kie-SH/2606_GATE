# Gate Futures Multi-Stream Dashboard API

本项目使用 `aiohttp` 提供 HTTP API、静态网页和 WebSocket JSON-RPC。后端可以动态增加行情流，例如 `BTC_USDT + 15m`。

## 目录

- `main.py`：默认启动入口，默认 `--host 0.0.0.0 --port 8088`
- `server/`：aiohttp 服务端、Gate WS 客户端、SQLite 存储、stream manager
- `static/`：前端看板和控制页面
- `doc/`：API 文档
- `db/`：SQLite 数据库
- `log/`：日志目录，默认写入 `log/server.log`

## 架构

```text
Gate WS client 1 ─┐
Gate WS client 2 ─┼─ JSON-RPC(gate.kline.update) ─> aiohttp server ─> SQLite
Gate WS client N ─┘                                      │
                                                        └─ JSON-RPC /ws ─> browser frontend
```

注意：Gate WS 模块只与 Gate 做数据交互，并把数据包装成 JSON-RPC 给 server；SQLite 只在 server 层处理。

## event_id

所有 JSON-RPC 消息都包含 `event_id`，格式类似：

```text
1782398587749-gate_BTC_USDT_15m-000123
```

它由 `unixtime_ms + 类型/stream + 进程内计数器` 组成，便于按时间排序和复盘。

## HTTP API

### `GET /`

行情看板页面。

### `GET /control`

控制页面，可以新增标的和周期。

### `GET /api/status`

返回服务状态、stream 列表、stream 运行状态、数据库计数。

### `GET /api/kline/recent?contract=BTC_USDT&interval=15m&limit=60`

返回近期已落地 K 线。

### `GET /api/kline/latest?contract=BTC_USDT&interval=15m`

返回指定 stream 的最新未落地 K 线更新。

## WebSocket JSON-RPC

地址：

```text
/ws
```

### 前端可调用方法

#### `stream.add`

新增一个行情流。server 会启动新的 Gate WS client。

```json
{"jsonrpc":"2.0","id":1,"method":"stream.add","params":{"contract":"BTC_USDT","interval":"15m"}}
```

#### `stream.list`

列出当前所有行情流和运行状态。

```json
{"jsonrpc":"2.0","id":2,"method":"stream.list"}
```

#### `kline.recent`

```json
{"jsonrpc":"2.0","id":3,"method":"kline.recent","params":{"contract":"BTC_USDT","interval":"15m","limit":60}}
```

#### `kline.latest`

```json
{"jsonrpc":"2.0","id":4,"method":"kline.latest","params":{"contract":"BTC_USDT","interval":"15m"}}
```

#### `server.status`

```json
{"jsonrpc":"2.0","id":5,"method":"server.status"}
```

### 后端主动推送通知

#### `server.hello`

前端连接 `/ws` 后，server 推送当前 stream 列表、状态、最新数据和近期 K 线。

#### `stream.status`

新增/启动 stream 时推送。

#### `gate.status`

Gate WS 连接状态、订阅状态变化时推送。

#### `kline.update`

server 收到 Gate JSON-RPC 数据后，写入 SQLite `kline_updates`，并推送给前端。

#### `kline.final`

server 判断 K 线最终落地后，写入 SQLite `kline_final`，并推送给前端。

`finalized_by`：

- `window_closed`：Gate 推送 `window_closed=True`
- `rollover_compensation`：新 K 线开始但上一根未收到 `window_closed=True`，用上一根最后一次 update 补偿

## SQLite 表

### `streams`

记录已添加行情流。

### `kline_updates`

保存所有实时更新。包含 `event_id`。

### `kline_final`

保存最终 K 线。包含：

- `event_id`：最终 K 线事件 ID
- `source_event_id`：来源 update 的事件 ID
- `finalized_by`

唯一键：

```text
(stream_key, kline_time)
```

## 启动

```bash
cd /vol1/1000/ssd/job/gate_futures_ws_client
. .venv/bin/activate
python main.py
```

默认：

```text
host=0.0.0.0
port=8088
db=db/market.sqlite3
log=log/server.log
```
