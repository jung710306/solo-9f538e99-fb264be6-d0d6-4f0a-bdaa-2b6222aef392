# PTPv2 双步透明时钟演练台（两路驻留时间核对 + 反向测距）

更换机房软件交换机后，用本演练台核对**两路 PTP 转发各自补了多少驻留时间（residence time）**。
FastAPI 提供控制/观测 API 与中文仪表盘，引擎在本地经真实 UDP 收发 PTPv2 报文，模拟一台双出口透明时钟（TC）：

- **正向链路（双步）**：`Sync` + `Follow_Up`（messageType 0x0 / 0x8），核对 TC 给 Follow_Up 补的驻留
- **反向测距链路（Delay 机制）**：`Delay_Req` + `Delay_Resp`（0x1 / 0x9），从钟经 TC 向主钟测距，
  TC 把 Delay_Req 入站→发往主钟的驻留补到 Delay_Resp，主钟用**实收时刻**填 receiveTimestamp

- 配对键：**时钟域 domainNumber + 源端口标识 sourcePortIdentity（ClockIdentity+portNumber）+ sequenceId**
- `Follow_Up` 允许先到：先缓存，`Sync` 到达后配对；超过配对超时仍缺一半则记录 `timeout/missing`
- 每条出口路径独立 FIFO：**先发出 Sync，再发出 Follow_Up**
- 驻留 = 该路 `Sync` 从入站 UDP 回调到本口 `sendto` 的单调时钟时长（`perf_counter_ns`）
- 转发 `Follow_Up` / 回送 `Delay_Resp` 前，把 **本路驻留（ns，按 PTP correctionField 的 2^-16 ns 定点编码）加到原修正值**
- 可从 `/docs` 一键调换入包顺序、暂缓/恢复任一路出口、设置单口延迟、发起反向测距；实时查看两路实收报文与修正值

## 快速开始（Docker Compose）

```bash
docker compose up --build          # 启动服务, 首次构建约 1~2 分钟
```

启动后：

| 入口 | 地址 | 说明 |
| --- | --- | --- |
| 仪表盘 | http://localhost:8000/ | 中文操作面 + 两路实收/驻留表，1~2s 自动刷新 |
| Swagger /docs | http://localhost:8000/docs | 全部 API 可在线试调 |
| OpenAPI | http://localhost:8000/openapi.json | 19 个路径 |
| 健康检查 | http://localhost:8000/healthz | |

UDP 端口（已映射到宿主机）：

- `3190/udp`：PTP 入站口（外部 GM / `scripts/ptp_drill.py` 可直接发报文）
- `3301/udp`、`3302/udp`：A/B 两路下游观测口（容器内引擎默认把转发报文发往同进程内置 sink，
  也可用 `scripts/collector.py` 或 tcpdump/Wireshark 在外部采集）
- 反向测距链路（每路四个 UDP 端点，容器内回环通信，已映射便于外部抓包/直连）：
  - A 路：从钟南口 `3401` / TC 南口 `3411` / TC 北口 `3421` / 主钟口 `3431`
  - B 路：从钟南口 `3402` / TC 南口 `3422` / TC 北口 `3432` / 主钟口 `3442`

可选 profile：

```bash
# 容器内自动跑正向链路完整场景核验(单口延迟/乱序/暂缓/超时/外部UDP), 35 项断言
docker compose --profile drill run --rm drill

# 容器内跑反向测距链路核验(基本探测/两路同号/在途冲突/并发/超时重试陈旧回包/视图重置), 24 项断言
docker compose --profile drill run --rm reverse-drill

# 容器内跑 28 个编解码+引擎单元测试
docker compose --profile test run --rm test
```

停止：`docker compose down`；审计日志在宿主机 `./data/events.jsonl`。

## 不用 Docker 的本地运行

需要 Python 3.11+（仅运行服务需要 fastapi + uvicorn；测试与演练客户端只用标准库 + `app.ptp`）：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m uvicorn app.api:app --host 0.0.0.0 --port 8000
# 或: python -m app
```

另开终端跑核验（会自动起场景并断言 35 项）：

```bash
python scripts/run_scenarios.py --base-url http://127.0.0.1:8000 \
    --udp-host 127.0.0.1 --udp-port 3190 \
    --report data/verify-report.json

# 反向测距链路核验(24 项断言, 只用 HTTP, UDP 在服务进程内闭环)
python scripts/run_reverse_scenarios.py --base-url http://127.0.0.1:8000 \
    --report data/reverse-verify-report.json
```

也可以用独立 UDP 客户端手工打报文：

```bash
python scripts/ptp_drill.py --order follow-first --gap-ms 80 --seq 3001   # 调换顺序
python scripts/ptp_drill.py --mode sync-only --seq 3002                   # 配对超时(缺 Follow)
python scripts/collector.py --port 3301 --name A路                         # 外部采集某一路
```

## /docs 操作路径（对应演练动作）

1. **正常基线**：`POST /api/drill/burst`，body `{"order":"sync-first","gap_ms":30}`
2. **调换入包顺序**：`POST /api/drill/reorder`（先发 Follow_Up 再发 Sync）
3. **暂缓一路出口**：`POST /api/paths/path-b/hold`（恢复用 `/api/paths/path-b/resume`）；
   暂停期间 B 路报文在队列积压、零实收，A 路照常；恢复后 B 按序补出，驻留含暂缓时长
4. **单口延迟**：`POST /api/paths/path-a/delay`，`{"delay_ms":120}` —— 延迟计入该路驻留
5. **配对超时**：`PUT /api/config` `{"pair_timeout_s":0.6}` 后调 `/api/drill/sync-only` 或 `/api/drill/follow-only`
6. **查看结果**：
   - `GET /api/residence`：每个配对 × 每路一行（驻留 ms、原修正、补入 ns、新修正）
   - `GET /api/pairs` / `GET /api/pair?sequence_id=...`：配对状态、顺序、missing、各路核算
   - `GET /api/paths/path-a/captured`、`.../path-b/captured`：两路观测口**实际收到**的报文（含 HEX 与修正值）
   - `GET /api/events`：全链路事件；`POST /api/reset` 清空运行记录

## 反向测距链路（Delay_Req / Delay_Resp）怎么用

一条出口路径上串四个真实 UDP 端点（同进程本地回环）：

```
样例从钟 :slave_south        透明时钟 TC                    样例主钟 :master_north
   3401/3402            南口 3411/3422  北口 3421/3432            3431/3442
     │  Delay_Req(0x1) ──────►│ 记 t_in, 同路同键在途则拒绝       │
     │  sourcePortIdentity    │ sendto 前记 t_out, 驻留=t_out-t_in │
     │  = 从钟, seq 给定      │──────── Delay_Req ──────────────►│ 实收时刻 t4
     │                        │                                  │ 按计划延迟回包
     │  Delay_Resp(0x9) ◄─────│ correction += 驻留×2^16          │◄──── Delay_Resp
     │  receiveTimestamp=t4   │ 只回送发起从钟的 UDP 地址         │  receiveTimestamp=t4
```

### /docs 操作路径

1. **发起探测**：`POST /api/reverse/probe`，body 选路 + 填序号/超时/主钟本次回包延迟：
   ```json
   {"path_id":"path-a","sequence_id":6001,"timeout_s":1.0,"master_reply_delay_ms":20}
   ```
   返回 `probe.status=ok` 时带：主钟 `receive_timestamp_ns`、TC 补入的 `residence_ns`、
   Delay_Resp 原始 HEX（54 字节）、主钟/请求方身份；`status=timeout` 表示未按时收到。
2. **两路同号同时探测**：对 `path-a`、`path-b` 用相同 `domain/clock_id/source_port/sequence_id`
   并发调用即可，两路状态机完全独立，互不冲突。
3. **同路同号在途拒绝**：同一 `path_id + 键` 上一轮未结束时再调，从钟直接返回 **HTTP 409**
   （`status=conflict`）；TC 网络侧对在途同键且请求方不同的 Delay_Req 也会计 `tc_delay_req_rejected`。
4. **同路并发不同序号**：同一路换不同 `sequence_id` 可并发探测，各自独立收包。
5. **超时重试 + 陈旧回包**：先把 `master_reply_delay_ms` 设得比 `timeout_s` 大（如 600ms vs 0.25s）
   制造超时；随后用**完全相同的 path/域/标识/序号**、较小延迟（20ms）立即重试。重试是新的一轮
   （`attempt=2`）并先收到新回包；第一轮的迟到旧回包到达时，从钟用
   `主钟 receiveTimestamp < 本轮请求发出时刻` 判为陈旧并丢弃（`stale_ignored` 计数、`slave-stale-drop` 事件），
   不计入新探测。仪表盘有"超时重试演练"按钮一键复现。
6. **查看结果**：
   - `GET /api/reverse/probes`：每次探测留档（状态、轮次、耗时、receiveTimestamp、驻留修正、丢弃旧包数）
   - `GET /api/reverse/tc`：每路在途 Delay_Req（发起方 UDP 地址、驻留）、四个端点实际端口、历史数量
   - `GET /api/reverse/stats`：从钟/TC/主钟全部计数 + 主钟延迟计划命中
   - `POST /api/reverse/master-plan`：不发探测，单独登记某请求键的主钟回包延迟

### 关键语义对照

| 任务要求 | 实现位置 |
| --- | --- |
| 从钟沿所选出口经本地 UDP 发 Delay_Req | `app/reverse.py` `ReverseLink.probe`（每路独立从钟 socket） |
| 透明时钟反向转给主钟 | `on_tc_south_datagram` → TC 北口 `sendto` 主钟口 |
| 主钟用实收时刻填 Delay_Resp 接收时间戳，沿请求 UDP 通道回包 | `on_master_datagram` / `_master_reply`（存 recv 墙钟，延迟后回填；回给收包地址） |
| TC 把 Delay_Req 入站→发往主钟驻留按 2^-16ns 定点加到 Delay_Resp 原修正，只回发起从钟 | `on_tc_north_datagram`（`correction_raw += residence_ns*65536`，回 `requester_addr`） |
| 两路可同域/同标识/同序号同时探测；同路可并发不同序号 | 状态按 `路径 → 键` 分桶，见 `tc_pending`/`slave_pending` |
| 同路同号未结束拒绝新请求 | 从钟 409（`slave_conflict`）+ TC 网络级拒绝（`tc_delay_req_rejected`） |
| 发请求即计时，按时返回回包与驻留，未收到报超时 | `probe` 内 `asyncio.wait_for`，返回 `ok/timeout` 完整记录 |
| 超时后原标识序号立即重试，迟到旧回包不算新探测 | 同请求方重试归档上一轮（`tc-retry`）；从钟按 receiveTimestamp 判陈旧丢弃 |

## 架构

```
 GM/演练客户端 (scripts/ptp_drill.py 或 /api/drill/* 注入器)
   │  UDP Sync(0x0) / Follow_Up(0x8), PTPv2 44B
   ▼
 ingress :3190 (asyncio DatagramProtocol, 收包即打 perf_counter_ns)
   │  parse_message → PairKey(domain, clockId, port, seq)
   ▼
 PairManager (Store)
   ├─ Sync 先到: 建记录, 两路立刻各排一个 Sync 任务; 启动超时看门狗
   ├─ Follow 先到: 缓存 follow_msg, 状态 awaiting-sync; Sync 到达后配对并按序补排
   ├─ 配对成功: status=paired, order=sync-first|follow-first, 取消看门狗
   └─ 超时: status=timeout, missing=follow|sync, 事件+JSONL 记录;
            孤儿 Follow 默认 drop(可配置 forward-raw)
   │
   ├──► PathWorker A (独立 asyncio.Queue + gate Event + delay_ms)
   │       Sync: (可选延迟) → sendto 前打 t_out → residence = t_out - t_in
   │       Follow: 排在 Sync 后 → correction_raw += residence_ns*65536 → 改写偏移8 → sendto
   │       ▼ UDP → 内置 sink :3301 → 解析实收留档 /api/paths/path-a/captured
   └──► PathWorker B (独立队列/闸门/延迟) → sink :3302 → /api/paths/path-b/captured
```

关键隔离性：两路各有独立队列与 worker；`hold` 只清该路 `gate`，另一路不受影响；
单路处理异常被捕获并计数，不会拖垮另一路或 API。

### 反向测距链路（同进程四路 UDP 拓扑）

```
 从钟(Slave)                透明时钟(TC)                  主钟(Master)
 :3401/3402  ──Delay_Req──▶ 南口:3411/3422  北口:3421/3432 ──Delay_Req──▶ :3431/3442
      ▲                       记 t_in/t_out, 驻留            实收 t4, 计划延迟
      │                       在途同键拒绝/重试归档
 ◀──Delay_Resp──────────  北口收 ◀─ correction+=驻留定点 ◀──Delay_Resp── (receiveTimestamp=t4)
 只回 requester_addr
```

## 目录

```
app/
  ptp.py            PTPv2 Sync/Follow_Up/Delay_Req/Delay_Resp 线格式编解码、correction 定点、PairKey
  config.py         环境变量配置(正向端口/超时/路径 + 反向四路端点/主钟默认延迟)
  store.py          配对记录、两路实收环形缓存、事件流、JSONL 审计
  engine.py         正向 UDP 入站/sink/出口 transport、配对看门狗、双路 worker、注入器
  reverse.py        反向测距链路: 两路各 从钟/TC/主钟 UDP 端点、在途/重试/陈旧判定、主钟延迟计划
  api.py            FastAPI 路由、lifespan、Pydantic 模型(24 个路径, 含 5 个 /api/reverse/*)
  static/index.html 零依赖中文仪表盘(正向配对 + 反向测距面板)
scripts/
  ptp_drill.py      独立 stdlib UDP GM 客户端(可在容器外/另一容器运行)
  collector.py      独立 UDP 下游采集器
  run_scenarios.py  正向端到端 35 项断言核验(报告 JSON + 退出码)
  run_reverse_scenarios.py 反向端到端 24 项断言核验(两路同号/在途冲突/超时重试陈旧回包)
tests/
  test_ptp_codec.py 编解码/定点修正/配对键(13 个, 含 Delay_Req/Delay_Resp 5 个)
  test_engine.py    正向真实 UDP 环回引擎测试(8 个)
  test_reverse.py   反向链路真实 UDP 环回测试(7 个: 全链路/两路同号/冲突/并发/超时重试/外部 socket/reset)
docker-compose.yml  ptp-tc + drill + reverse-drill + test(profile)
Dockerfile          python:3.11-slim + uvicorn
```

## 测试

```bash
python -m unittest discover -s tests -v     # 28 个测试
python scripts/run_scenarios.py             # 需先启动服务, 正向 35 项 E2E 断言
python scripts/run_reverse_scenarios.py     # 反向 24 项 E2E 断言
```

实测结果与环境限制见 **[DELIVERY.md](DELIVERY.md)**。
