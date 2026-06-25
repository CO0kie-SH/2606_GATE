# Gate Futures 多标的 K 线看板

一个基于 `aiohttp` 的 Gate 永续合约 WebSocket 行情看板工具，支持多标的/多周期 K 线订阅、SQLite 数据落盘、JSON-RPC 实时推送、前端看板展示和控制页面动态新增行情流。

## 核心能力
- 使用 `aiohttp` 连接 Gate Futures WebSocket
- 默认订阅 `BTC_USDT_15m`
- 支持在控制页面动态新增标的/周期，例如 `BTC_USDT_1m`、`BTC_USDT_15m`、`ETH_USDT_15m`
- 每个新增行情流会启动独立 Gate WebSocket client
- Gate WS 模块只负责与 Gate 做数据交互，不直接处理 SQLite
- server 层统一处理 SQLite 入库、K 线最终落地判断和前端广播
- 前端通过 aiohttp WebSocket `/ws` 与 server 通信
- 全程使用 JSON-RPC 2.0 传输
- 每条 JSON-RPC 消息带 `event_id`，由 `unixtime_ms + 类型/stream + 递增计数` 组成，便于复盘
- 保存所有实时 K 线更新到 SQLite 表 `kline_updates`
- 保存最终落地 K 线到 SQLite 表 `kline_final`
- 支持 `window_closed` 确认收盘
- 支持 `rollover_compensation` 补偿收盘：新 K 线开始但上一根未收到 `window_closed=True` 时，用上一根最后一次 update 补偿落地
- 提供前端看板页面，显示近期已落地 K 线和最新未落地价格
- 提供控制页面，支持新增行情流并查看 stream 状态
- 输出运行日志到 `log/server.log`
- 使用 rotating log，避免日志文件无限增长
- 保留早期 CSV / 单 SQLite 采集脚本，方便单独测试

## 项目结构
```text
gate_futures_ws_client/
├── main.py                         # 主入口，默认 0.0.0.0:8088
├── requirements.txt                # Python 依赖
├── README.md                       # 项目说明
├── README2.md                      # 参考文档格式样例
├── server/
│   ├── __init__.py
│   ├── app.py                      # aiohttp HTTP/API/WS 服务端
│   ├── gate_client.py              # Gate WS client，仅负责 Gate 数据交互并产出 JSON-RPC
│   ├── jsonrpc.py                  # JSON-RPC 与 event_id 工具
│   ├── storage.py                  # SQLite 表结构与读写
│   └── stream_manager.py           # 多 stream 管理、入库、K 线最终落地判断
├── static/
│   ├── index.html                  # 行情看板页面
│   ├── control.html                # 控制页面
│   ├── app.js                      # 看板前端逻辑
│   ├── control.js                  # 控制页面前端逻辑
│   └── style.css                   # 页面样式
├── doc/
│   └── API.md                      # API / JSON-RPC 文档
├── db/
│   └── market.sqlite3              # 默认 SQLite 数据库
├── log/
│   └── server.log                  # 服务运行日志
└── scripts/
    ├── read_btcusdt_1m.py          # 早期 CSV 采集脚本
    └── read_btcusdt_1m_sqlite.py   # 早期单 SQLite 采集脚本
```

## 环境要求
- Python 3.11+
- 依赖：`aiohttp`

安装依赖：
```bash
cd /vol1/1000/ssd/job/gate_futures_ws_client
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
```

## 运行方式
默认运行：
```bash
cd /vol1/1000/ssd/job/gate_futures_ws_client
. .venv/bin/activate
python main.py
```

默认参数：
```text
--host 0.0.0.0
--port 8088
--db db/market.sqlite3
--log-dir log
```

本机测试运行：
```bash
python main.py --host 127.0.0.1 --port 8088
```

指定数据库和日志目录：
```bash
python main.py --host 0.0.0.0 --port 8088 --db db/market.sqlite3 --log-dir log
```

## 页面入口
行情看板：
```text
http://127.0.0.1:8088/
```

控制页面：
```text
http://127.0.0.1:8088/control
```

局域网访问时，将 `127.0.0.1` 替换为服务器 IP。

## 命令行参数
```bash
python main.py [--host HOST] [--port PORT] [--db DB_PATH] [--log-dir LOG_DIR]
```

参数说明：
- `--host`：监听地址，默认 `0.0.0.0`
- `--port`：监听端口，默认 `8088`
- `--db`：SQLite 数据库路径，默认 `db/market.sqlite3`
- `--log-dir`：日志目录，默认 `log`

## 默认行情流
首次启动且数据库中没有 stream 记录时，系统默认创建：
```text
BTC_USDT_15m
```

即：
```text
contract = BTC_USDT
interval = 15m
```

## 控制页面说明
控制页面路径：
```text
/control
```

可新增行情流：
```text
contract = BTC_USDT
interval = 15m
```

新增后生成：
```text
stream_key = BTC_USDT_15m
```

新增成功后：
- server 写入 `streams` 表
- server 启动新的 Gate WS client
- Gate WS client 订阅对应 K 线
- Gate 数据以 JSON-RPC 形式传回 server
- server 统一写入 SQLite
- server 通过 `/ws` 推送给前端

## 数据流说明
```text
Gate WebSocket Client 1 ─┐
Gate WebSocket Client 2 ─┼─ JSON-RPC(gate.kline.update) ─> aiohttp server ─> SQLite
Gate WebSocket Client N ─┘                                      │
                                                                └─ JSON-RPC /ws ─> browser frontend
```

职责边界：
- `gate_client.py`：只连接 Gate、订阅 Gate、接收 Gate 数据、生成 JSON-RPC
- `stream_manager.py`：处理 Gate JSON-RPC、入库、判断最终 K 线、广播给前端
- `storage.py`：只负责 SQLite 表结构和读写
- `app.py`：提供 HTTP API、静态页面和 `/ws` JSON-RPC 服务

## JSON-RPC 说明
所有 WebSocket 消息使用 JSON-RPC 2.0。

示例：
```json
{
  "jsonrpc": "2.0",
  "event_id": "1782399897737-gate_BTC_USDT_15m-000024",
  "method": "kline.update",
  "params": {
    "event_id": "1782399897737-gate_BTC_USDT_15m-000024",
    "stream_key": "BTC_USDT_15m",
    "contract": "BTC_USDT",
    "interval": "15m",
    "close": "59391.8"
  }
}
```

`event_id` 格式：
```text
unixtime_ms-事件类型/stream-递增计数
```

例如：
```text
1782399897737-gate_BTC_USDT_15m-000024
```

用途：
- 复盘事件顺序
- 对齐 SQLite 数据
- 对齐日志
- 排查前端显示与后端入库差异

## WebSocket JSON-RPC 方法
地址：
```text
/ws
```

### `stream.add`
新增行情流。

请求：
```json
{"jsonrpc":"2.0","id":1,"method":"stream.add","params":{"contract":"BTC_USDT","interval":"15m"}}
```

### `stream.list`
查看当前行情流和运行状态。

请求：
```json
{"jsonrpc":"2.0","id":2,"method":"stream.list"}
```

### `kline.recent`
查询近期已落地 K 线。

请求：
```json
{"jsonrpc":"2.0","id":3,"method":"kline.recent","params":{"contract":"BTC_USDT","interval":"15m","limit":60}}
```

### `kline.latest`
查询最新未落地 K 线。

请求：
```json
{"jsonrpc":"2.0","id":4,"method":"kline.latest","params":{"contract":"BTC_USDT","interval":"15m"}}
```

### `server.status`
查询 server 状态。

请求：
```json
{"jsonrpc":"2.0","id":5,"method":"server.status"}
```

## 后端主动推送事件
### `server.hello`
前端连接 `/ws` 后立即推送：
- streams
- stream_status
- counts
- latest
- recent

### `stream.status`
新增或启动 stream 时推送。

### `gate.status`
Gate WS 连接、订阅状态变化时推送。

### `kline.update`
每次收到 Gate K 线实时更新后推送。

### `kline.final`
一根 K 线最终落地后推送。

`finalized_by` 可能为：
- `window_closed`：Gate 明确推送 `window_closed=True`
- `rollover_compensation`：新 K 线开始但上一根未收到 `window_closed=True`，用上一根最后一次 update 补偿

## HTTP API
### `GET /`
返回行情看板页面。

### `GET /control`
返回控制页面。

### `GET /api/status`
返回服务状态。

### `GET /api/kline/recent?contract=BTC_USDT&interval=15m&limit=60`
返回近期已落地 K 线。

### `GET /api/kline/latest?contract=BTC_USDT&interval=15m`
返回最新未落地 K 线。

详细说明见：
```text
doc/API.md
```

## SQLite 数据文件
默认数据库：
```text
db/market.sqlite3
```

### `streams`
记录已添加行情流。

字段：
- `stream_key`
- `contract`
- `interval`
- `enabled`
- `created_at_ms`

### `kline_updates`
记录所有实时 K 线推送。

核心字段：
- `event_id`
- `recv_time_ms`
- `kline_time`
- `interval`
- `contract`
- `stream_key`
- `open`
- `high`
- `low`
- `close`
- `volume`
- `amount`
- `window_closed`
- `raw_json`
- `created_at_ms`

### `kline_final`
记录最终落地 K 线。

核心字段：
- `event_id`
- `source_event_id`
- `recv_time_ms`
- `kline_time`
- `interval`
- `contract`
- `stream_key`
- `open`
- `high`
- `low`
- `close`
- `volume`
- `amount`
- `window_closed`
- `finalized_by`
- `raw_json`
- `created_at_ms`

唯一约束：
```text
(stream_key, kline_time)
```

## 日志说明
日志目录：
```text
log/
```

默认日志文件：
```text
log/server.log
```

日志内容包括：
- server 启动和关闭
- 前端 WS 连接/断开
- stream 新增和启动
- Gate WS 连接状态
- Gate 订阅状态
- JSON-RPC 广播事件
- K 线最终落地
- 错误堆栈

## 早期单脚本说明
项目保留两个早期测试脚本。

### CSV 采集脚本
```bash
python scripts/read_btcusdt_1m.py
```

默认输出：
```text
db/btcusdt_1m_updates.csv
db/btcusdt_1m_final.csv
```

### 单 SQLite 采集脚本
```bash
python scripts/read_btcusdt_1m_sqlite.py
```

默认输出：
```text
db/btcusdt_1m.sqlite3
```

说明：这两个脚本主要用于早期验证 Gate K 线推送、`window_closed` 和 SQLite 结构，正式看板服务推荐使用 `python main.py`。

## 运行验证记录
已完成以下验证：
- 使用 Gate 文档确认 `futures.candlesticks` 订阅格式
- 使用 aiohttp WebSocket 成功订阅 `BTC_USDT` K 线
- CSV 版本连续运行 70 秒，确认 `window_closed=False/True` 行为差异
- SQLite 单脚本版本连续运行 130 秒，写入 `kline_updates` 与 `kline_final`
- aiohttp server 版本验证 `/api/status`、`/api/kline/latest`、`/api/kline/recent`
- 验证 `/ws` JSON-RPC 可接收 `kline.update`
- 验证控制页面新增 `BTC_USDT_15m` 后，server 启动新 Gate WS client
- 验证 SQLite 中同时存在 `BTC_USDT_1m` 和 `BTC_USDT_15m` 更新记录
- 验证默认 stream 已调整为 `BTC_USDT_15m`

## 版本
当前版本：`26.6.25A`
最后更新：`2026-06-25`

## 更新日志
### 26.6.25A (2026-06-25)
- 新增：Gate Futures WebSocket K 线采集项目
- 新增：使用 `aiohttp` 连接 Gate `futures.candlesticks`
- 新增：CSV 采集脚本，分别保存实时更新和最终 K 线
- 新增：SQLite 采集脚本，写入 `kline_updates` 与 `kline_final`
- 新增：`window_closed=True` 最终 K 线确认逻辑
- 新增：`rollover_compensation` 补偿收盘逻辑
- 新增：aiohttp server，提供 HTTP API、静态页面和 `/ws` WebSocket
- 新增：前端行情看板，显示最新未落地价格和近期已落地 K 线
- 新增：JSON-RPC 2.0 前后端通信协议
- 新增：控制页面 `/control`，支持动态新增标的/周期
- 新增：多 stream 管理，每个 stream 对应独立 Gate WS client
- 调整：Gate WS client 只负责 Gate 数据交互，不直接处理 SQLite
- 调整：SQLite 入库统一放在 server 层处理
- 新增：所有 JSON-RPC 消息加入 `event_id`，便于复盘
- 新增：`log/` 专用日志目录和 rotating `server.log`
- 新增：`main.py` 主入口，默认 `--host 0.0.0.0 --port 8088`
- 调整：默认行情流改为 `BTC_USDT_15m`
- 文档：按统一项目文档格式重写 README
