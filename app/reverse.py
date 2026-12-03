"""PTPv2 反向测距链路(Delay_Req / Delay_Resp)演练引擎。

一条出口路径(path-a / path-b)上串起四个真实 UDP 端点, 全部在同一进程内
经本地 UDP 栈收发, 按 IEEE 1588-2008 报文格式:

    样例从钟(slave)                 透明时钟(TC)                    样例主钟(master)
      :tc_south 区域                   南:tc_south_port                 :master_north_port
      :slave_south_port        ┌────── 入: Delay_Req ───────┐
        Delay_Req ────────────►│                            ├──── Delay_Req ───────────►│
        (sourcePortIdentity    │ 记 t_in; 同路同键在途则拒绝  │ 北:tc_north_port           │ 实收时刻 t4
         = 从钟, seq 给定)     │ 北行 sendto 前记 t_out      │                            │ 按计划延迟回包
                              │                            │◄──── Delay_Resp ───────────┤ receiveTimestamp=t4
        Delay_Resp ◄──────────│ 驻留=(t_out-t_in)          │ correction 初值 0
        receiveTimestamp=t4   │ 按 2^-16 ns 定点累加到      │
        correction=TC驻留      │ Delay_Resp 原 correction;  │
                              │ 只回送给发起的从钟地址       │

关键语义(与任务要求逐条对应):
  * 配对键仍为 domainNumber + 请求方 sourcePortIdentity(ClockIdentity+portNumber)
    + sequenceId; 两路互不影响, 可同时用相同域/标识/序号探测。
  * 同一路同一键在途(未收到回包或未超时)时, TC 拒绝新 Delay_Req(409/计数+事件)。
  * 主钟"本次回包延迟"按请求键在计划表里取(毫秒), 用 asyncio 定时器延后回包,
    以制造可控超时; Delay_Resp 的 receiveTimestamp 始终填**主钟实收时刻**。
  * 从钟发出请求即开始计时; 按时收到则回传 Delay_Resp 与补入的驻留, 超时报告 timeout。
  * 超时后可用原标识/原序号立即重试; 重试产生新的一轮(attempt+1), 迟到的旧回包
    到达时从钟用 receiveTimestamp < 本轮请求发出时刻 判定为陈旧回包并丢弃, 不计入新探测。
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Optional

from .config import ReversePathConfig
from .ptp import (
    CORRECTION_SCALE,
    MSG_DELAY_REQ,
    MSG_DELAY_RESP,
    PairKey,
    PtpError,
    build_delay_req,
    build_delay_resp,
    clock_id_from_hex,
    parse_message,
    patch_correction,
)
from .store import perf_now, wall_now

# 演练用固定身份
MASTER_CLOCK_ID = b"\x02\x00\x00\xff\xfe\x00\x00\x01"
SLAVE_CLOCK_ID = b"\x02\x00\x00\xff\xfe\x00\x00\x02"
MASTER_SOURCE_PORT = 1

# 判定迟到旧回包的时钟余量: 主钟 receiveTimestamp 早于本轮请求发出时刻超过该值即陈旧
STALE_SLACK_NS = 5_000_000  # 5 ms


def wall_ns() -> int:
    """墙钟纳秒(time.time_ns), 用于 PTP 时间戳与跨实体新旧判定。"""
    return time.time_ns()


def wall_ns_to_seconds_nanos(ts_ns: int) -> tuple[int, int]:
    sec, rem = divmod(ts_ns, 1_000_000_000)
    return sec, rem


# --------------------------------------------------------------------- 数据模型
@dataclass
class MasterPlanEntry:
    """主钟对某个请求键的本次回包延迟计划(可跨重试保留, 直到被覆盖/重置)。"""

    key_str: str
    reply_delay_ms: float
    created_wall: str = field(default_factory=wall_now)
    hits: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key_str,
            "reply_delay_ms": self.reply_delay_ms,
            "created_wall": self.created_wall,
            "hits": self.hits,
        }


@dataclass
class TcPendingEntry:
    """TC 南向收到、尚未结束的一次 Delay_Req(按 路径+键 唯一)。"""

    path_id: str
    key: PairKey
    attempt: int
    requester_addr: tuple[str, int]
    ingress_perf_ns: int
    ingress_wall_ns: int
    ingress_wall: str
    egress_perf_ns: Optional[int] = None
    egress_wall: Optional[str] = None
    residence_ns: Optional[int] = None
    forwarded_resp: bool = False
    stale_resp_forwarded: int = 0
    finished: bool = False
    finished_wall: Optional[str] = None
    note: Optional[str] = None


@dataclass
class ProbeRecord:
    """一次从钟探测(一次 attempt)的完整留档。"""

    path_id: str
    key_str: str
    domain: int
    clock_id: str
    source_port: int
    sequence_id: int
    attempt: int
    requested_timeout_s: float
    master_reply_delay_ms: float
    status: str  # ok | timeout | conflict | error
    sent_wall: str
    sent_wall_ns: int
    finished_wall: Optional[str] = None
    elapsed_ms: Optional[float] = None
    receive_timestamp_ns: Optional[int] = None
    receive_seconds: Optional[int] = None
    receive_nanos: Optional[int] = None
    correction_raw: Optional[int] = None
    correction_ns: Optional[float] = None
    residence_ns: Optional[float] = None  # 从 Delay_Resp correction 解出的 TC 驻留(ns)
    stale_ignored: int = 0
    master_clock_id: Optional[str] = None
    request_clock_id: Optional[str] = None
    request_port: Optional[int] = None
    hex_frame: Optional[str] = None
    note: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {k: v for k, v in self.__dict__.items()}


# --------------------------------------------------------------------- UDP 协议
class _SlaveSouthProtocol(asyncio.DatagramProtocol):
    def __init__(self, link: "ReverseLink", path_id: str):
        self.link = link
        self.path_id = path_id

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        self.link.on_slave_datagram(self.path_id, data, addr)

    def error_received(self, exc: Exception) -> None:
        self.link.store.add_event("reverse-udp-error", f"从钟 {self.path_id} UDP 错误: {exc}")


class _TcSouthProtocol(asyncio.DatagramProtocol):
    def __init__(self, link: "ReverseLink", path_id: str):
        self.link = link
        self.path_id = path_id

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        self.link.on_tc_south_datagram(self.path_id, data, addr)

    def error_received(self, exc: Exception) -> None:
        self.link.store.add_event("reverse-udp-error", f"TC 南向 {self.path_id} UDP 错误: {exc}")


class _TcNorthProtocol(asyncio.DatagramProtocol):
    def __init__(self, link: "ReverseLink", path_id: str):
        self.link = link
        self.path_id = path_id

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        self.link.on_tc_north_datagram(self.path_id, data, addr)

    def error_received(self, exc: Exception) -> None:
        self.link.store.add_event("reverse-udp-error", f"TC 北向 {self.path_id} UDP 错误: {exc}")


class _MasterNorthProtocol(asyncio.DatagramProtocol):
    def __init__(self, link: "ReverseLink", path_id: str):
        self.link = link
        self.path_id = path_id

    def datagram_received(self, data: bytes, addr: tuple) -> None:
        self.link.on_master_datagram(self.path_id, data, addr)

    def error_received(self, exc: Exception) -> None:
        self.link.store.add_event("reverse-udp-error", f"主钟 {self.path_id} UDP 错误: {exc}")


@dataclass
class _PathSockets:
    cfg: ReversePathConfig
    slave_transport: Optional[asyncio.DatagramTransport] = None
    tc_south_transport: Optional[asyncio.DatagramTransport] = None
    tc_north_transport: Optional[asyncio.DatagramTransport] = None
    master_transport: Optional[asyncio.DatagramTransport] = None
    slave_port: Optional[int] = None
    tc_south_actual: Optional[int] = None
    tc_north_actual: Optional[int] = None
    master_actual: Optional[int] = None


class ReverseLink:
    """反向测距链路: 两路各自独立的 从钟/TC/主钟 UDP 拓扑与状态机。"""

    def __init__(self, settings: Any, store: Any):
        self.settings = settings
        self.store = store
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.sockets: dict[str, _PathSockets] = {c.path_id: _PathSockets(c) for c in settings.reverse_paths}
        # 从钟: 路径 -> 键 -> (在途 future, 记录, 任务)
        self.slave_pending: dict[str, dict[str, tuple[asyncio.Future, ProbeRecord, asyncio.Task]]] = {
            c.path_id: {} for c in settings.reverse_paths
        }
        # TC: 路径 -> 键 -> 在途条目; 历史(已结束, 供迟到回包匹配)
        self.tc_pending: dict[str, dict[str, TcPendingEntry]] = {c.path_id: {} for c in settings.reverse_paths}
        self.tc_history: dict[str, deque[tuple[str, TcPendingEntry]]] = {
            c.path_id: deque(maxlen=settings.reverse_history_keep) for c in settings.reverse_paths
        }
        # 主钟回包延迟计划: 键 -> 计划(两路共享同一份计划, 同键同延迟)
        self.master_plans: dict[str, MasterPlanEntry] = {}
        self.records: deque[ProbeRecord] = deque(maxlen=settings.reverse_history_keep)
        self.master_tasks: set[asyncio.Task] = set()
        self.stats = {
            "slave_probes": 0,
            "slave_ok": 0,
            "slave_timeout": 0,
            "slave_conflict": 0,
            "slave_stale_ignored": 0,
            "slave_errors": 0,
            "tc_delay_req_received": 0,
            "tc_delay_req_forwarded": 0,
            "tc_delay_req_rejected": 0,
            "tc_delay_resp_received": 0,
            "tc_delay_resp_forwarded": 0,
            "tc_stale_resp_forwarded": 0,
            "tc_unsolicited_resp": 0,
            "master_delay_req_received": 0,
            "master_delay_resp_sent": 0,
            "master_plan_hits": 0,
        }

    # ------------------------------------------------------------- 生命周期
    async def start(self) -> None:
        self.loop = asyncio.get_running_loop()
        for pid, sk in self.sockets.items():
            cfg = sk.cfg
            sk.slave_transport, _ = await self._endpoint(
                lambda pid=pid: _SlaveSouthProtocol(self, pid), cfg.bind_host, cfg.slave_south_port
            )
            sk.slave_port = sk.slave_transport.get_extra_info("socket").getsockname()[1]
            sk.tc_south_transport, _ = await self._endpoint(
                lambda pid=pid: _TcSouthProtocol(self, pid), cfg.bind_host, cfg.tc_south_port
            )
            sk.tc_south_actual = sk.tc_south_transport.get_extra_info("socket").getsockname()[1]
            sk.tc_north_transport, _ = await self._endpoint(
                lambda pid=pid: _TcNorthProtocol(self, pid), cfg.bind_host, cfg.tc_north_port
            )
            sk.tc_north_actual = sk.tc_north_transport.get_extra_info("socket").getsockname()[1]
            sk.master_transport, _ = await self._endpoint(
                lambda pid=pid: _MasterNorthProtocol(self, pid), cfg.bind_host, cfg.master_north_port
            )
            sk.master_actual = sk.master_transport.get_extra_info("socket").getsockname()[1]
        self.store.add_event(
            "reverse-started",
            "PTPv2 反向测距链路(Delay_Req/Delay_Resp)已启动: 两路各含 从钟/TC/主钟 四个 UDP 端点",
            endpoints=self.endpoint_info(),
        )

    async def stop(self) -> None:
        for tasks in self.slave_pending.values():
            for _fut, _rec, task in list(tasks.values()):
                task.cancel()
        for task in list(self.master_tasks):
            task.cancel()
        for sk in self.sockets.values():
            for tr in (sk.slave_transport, sk.tc_south_transport, sk.tc_north_transport, sk.master_transport):
                if tr is not None:
                    tr.close()

    async def _endpoint(self, factory: Any, host: str, port: int) -> Any:
        assert self.loop is not None
        return await self.loop.create_datagram_endpoint(factory, local_addr=(host, port))

    def endpoint_info(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for pid, sk in self.sockets.items():
            out[pid] = {
                "slave_south": f"{sk.cfg.bind_host}:{sk.slave_port}",
                "tc_south": f"{sk.cfg.bind_host}:{sk.tc_south_actual}",
                "tc_north": f"{sk.cfg.bind_host}:{sk.tc_north_actual}",
                "master_north": f"{sk.cfg.bind_host}:{sk.master_actual}",
            }
        return out

    def reset(self) -> None:
        for tasks in self.slave_pending.values():
            for _fut, _rec, task in list(tasks.values()):
                task.cancel()
            tasks.clear()
        self.slave_pending = {c.path_id: {} for c in self.settings.reverse_paths}
        self.tc_pending = {c.path_id: {} for c in self.settings.reverse_paths}
        for dq in self.tc_history.values():
            dq.clear()
        self.master_plans.clear()
        self.records.clear()
        for k in self.stats:
            self.stats[k] = 0
        self.store.add_event("reverse-reset", "反向测距链路运行记录与在途探测已清空")

    # ------------------------------------------------------------- 主钟计划
    def plan_master_delay(self, key_str: str, reply_delay_ms: float) -> MasterPlanEntry:
        """登记/覆盖主钟对某请求键的本次回包延迟(ms), 返回计划条目。"""
        entry = MasterPlanEntry(key_str=key_str, reply_delay_ms=max(0.0, float(reply_delay_ms)))
        self.master_plans[key_str] = entry
        self.store.add_event(
            "master-plan",
            f"主钟回包延迟计划 {key_str}: {entry.reply_delay_ms:.3f} ms",
            key=key_str, reply_delay_ms=entry.reply_delay_ms,
        )
        return entry

    def list_plans(self) -> list[dict[str, Any]]:
        return [e.to_dict() for e in self.master_plans.values()]

    # ------------------------------------------------------------- 从钟发起
    async def probe(
        self,
        *,
        path_id: str,
        domain: int,
        clock_id_hex: str,
        source_port: int,
        sequence_id: int,
        timeout_s: float,
        master_reply_delay_ms: Optional[float],
    ) -> ProbeRecord:
        """从钟沿指定出口发起一次 Delay_Req 探测并等待 Delay_Resp/超时。"""
        if path_id not in self.sockets:
            raise KeyError(f"unknown path: {path_id}")
        clock = clock_id_from_hex(clock_id_hex)
        key = PairKey(domain, clock.hex(), source_port, sequence_id)
        key_str = str(key)

        # 同路同号在途: 拒绝新请求(从钟侧先挡一道, TC 侧还有网络级拒绝)
        if key_str in self.slave_pending[path_id]:
            self.stats["slave_conflict"] += 1
            rec = ProbeRecord(
                path_id=path_id, key_str=key_str, domain=domain, clock_id=clock.hex(),
                source_port=source_port, sequence_id=sequence_id, attempt=0,
                requested_timeout_s=timeout_s, master_reply_delay_ms=master_reply_delay_ms or 0.0,
                status="conflict", sent_wall=wall_now(), sent_wall_ns=wall_ns(),
                finished_wall=wall_now(), note="同路同号探测尚未结束, 拒绝新请求",
            )
            self.records.append(rec)
            self.store.add_event("slave-reject", f"从钟 {path_id} 拒绝在途重复请求 {key_str}", key=key_str)
            return rec

        if master_reply_delay_ms is not None:
            self.plan_master_delay(key_str, master_reply_delay_ms)
        plan = self.master_plans.get(key_str)
        effective_delay_ms = plan.reply_delay_ms if plan else self.settings.reverse_master_default_delay_ms

        attempt = self._next_attempt(path_id, key_str)
        frame = build_delay_req(
            domain=domain, sequence_id=sequence_id, clock_id=clock, source_port=source_port
        )
        sent_ns = wall_ns()
        rec = ProbeRecord(
            path_id=path_id, key_str=key_str, domain=domain, clock_id=clock.hex(),
            source_port=source_port, sequence_id=sequence_id, attempt=attempt,
            requested_timeout_s=timeout_s, master_reply_delay_ms=effective_delay_ms,
            status="running", sent_wall=wall_now(), sent_wall_ns=sent_ns,
        )
        future: asyncio.Future = self.loop.create_future()
        watchdog = self.loop.create_task(self._probe_watchdog(path_id, key_str, timeout_s))
        self.slave_pending[path_id][key_str] = (future, rec, watchdog)
        self.stats["slave_probes"] += 1

        sk = self.sockets[path_id]
        assert sk.slave_transport is not None and sk.tc_south_actual is not None
        t0 = perf_now()
        sk.slave_transport.sendto(frame, (sk.cfg.bind_host, sk.tc_south_actual))
        self.store.add_event(
            "slave-delay-req",
            f"从钟 {path_id} 发出 Delay_Req {key_str} attempt={attempt}, 超时 {timeout_s:.3f}s, "
            f"主钟计划延迟 {effective_delay_ms:.3f}ms",
            path_id=path_id, key=key_str, attempt=attempt, timeout_s=timeout_s,
            master_reply_delay_ms=effective_delay_ms,
        )
        try:
            payload = await asyncio.wait_for(future, timeout=timeout_s)
            rec.status = "ok"
            rec.receive_seconds = payload["receive_seconds"]
            rec.receive_nanos = payload["receive_nanos"]
            rec.receive_timestamp_ns = payload["receive_timestamp_ns"]
            rec.correction_raw = payload["correction_raw"]
            rec.correction_ns = payload["correction_ns"]
            rec.residence_ns = payload["correction_ns"]  # 主钟初值 0, correction 即 TC 补入驻留
            rec.stale_ignored = payload["stale_ignored"]
            rec.master_clock_id = payload["master_clock_id"]
            rec.request_clock_id = payload["request_clock_id"]
            rec.request_port = payload["request_port"]
            rec.hex_frame = payload["hex"]
            self.stats["slave_ok"] += 1
            self.store.add_event(
                "slave-delay-resp-ok",
                f"从钟 {path_id} 按时实收 Delay_Resp {key_str} attempt={attempt}: "
                f"receiveTimestamp={rec.receive_timestamp_ns}, TC驻留={rec.residence_ns:.3f}ns, "
                f"期间丢弃陈旧回包 {rec.stale_ignored} 个",
                path_id=path_id, key=key_str, attempt=attempt,
                receive_timestamp_ns=rec.receive_timestamp_ns,
                correction_ns=round(rec.correction_ns, 6), stale_ignored=rec.stale_ignored,
            )
        except asyncio.TimeoutError:
            rec.status = "timeout"
            rec.note = f"{timeout_s:.3f}s 内未收到本轮 Delay_Resp; 可用原标识/原序号立即重试"
            self.stats["slave_timeout"] += 1
            self.store.add_event(
                "slave-timeout",
                f"从钟 {path_id} 探测超时 {key_str} attempt={attempt} (>{timeout_s:.3f}s); "
                f"在途条目保留, 等待迟到旧回包",
                path_id=path_id, key=key_str, attempt=attempt, timeout_s=timeout_s,
            )
        except Exception as exc:  # pragma: no cover - 防御
            rec.status = "error"
            rec.note = f"{type(exc).__name__}: {exc}"
            self.stats["slave_errors"] += 1
            self.store.add_event("slave-error", f"从钟 {path_id} 探测异常 {key_str}: {exc}", key=key_str)
        finally:
            watchdog.cancel()
            self.slave_pending[path_id].pop(key_str, None)
            rec.finished_wall = wall_now()
            rec.elapsed_ms = round((perf_now() - t0) / 1e6, 6)
            self.records.append(rec)
        return rec

    def _next_attempt(self, path_id: str, key_str: str) -> int:
        """同一 路径+键 的探测轮次: 看在途/历史里出现过几次。"""
        n = 1
        for r in self.records:
            if r.path_id == path_id and r.key_str == key_str:
                n = max(n, r.attempt + 1)
        return n

    async def _probe_watchdog(self, path_id: str, key_str: str, timeout_s: float) -> None:
        # future 自带 wait_for 超时; 该任务仅占位, 便于停止时统一取消
        try:
            await asyncio.sleep(timeout_s + 5.0)
        except asyncio.CancelledError:
            return

    # ----------------------------------------------------- 从钟收 Delay_Resp
    def on_slave_datagram(self, path_id: str, data: bytes, addr: tuple) -> None:
        try:
            msg = parse_message(data)
        except PtpError as exc:
            self.stats["slave_errors"] += 1
            self.store.add_event("reverse-parse-error", f"从钟 {path_id} 解析失败: {exc}", length=len(data))
            return
        if msg.message_type != MSG_DELAY_RESP:
            self.store.add_event(
                "slave-unexpected", f"从钟 {path_id} 收到非 Delay_Resp 报文 {msg.message_type_name}"
            )
            return
        key_str = str(PairKey(msg.domain, msg.request_clock_id or msg.clock_id,
                              msg.request_port or msg.source_port, msg.sequence_id))
        pending = self.slave_pending.get(path_id, {}).get(key_str)
        if pending is None:
            # 没有在途探测(或上一轮已超时且条目已清理): 迟到回包, 直接丢弃
            self.stats["slave_stale_ignored"] += 1
            self.store.add_event(
                "slave-stale-drop",
                f"从钟 {path_id} 丢弃无在途探测的 Delay_Resp {key_str}(迟到旧回包)",
                path_id=path_id, key=key_str,
            )
            return
        future, rec, _task = pending
        recv_ts_ns = msg.origin_timestamp_ns or 0
        # 新旧判定: 主钟 receiveTimestamp 必须不早于本轮请求发出时刻(留 5ms 余量)
        if recv_ts_ns < rec.sent_wall_ns - STALE_SLACK_NS:
            rec.stale_ignored += 1
            self.stats["slave_stale_ignored"] += 1
            self.store.add_event(
                "slave-stale-drop",
                f"从钟 {path_id} 丢弃上一轮迟到 Delay_Resp {key_str} attempt={rec.attempt}: "
                f"主钟 receiveTimestamp={recv_ts_ns} 早于本轮请求发出 {rec.sent_wall_ns}",
                path_id=path_id, key=key_str, attempt=rec.attempt,
                receive_timestamp_ns=recv_ts_ns, sent_wall_ns=rec.sent_wall_ns,
            )
            return
        if future.done():  # pragma: no cover - 防御
            return
        future.set_result({
            "receive_seconds": msg.origin_seconds,
            "receive_nanos": msg.origin_nanos,
            "receive_timestamp_ns": recv_ts_ns,
            "correction_raw": msg.correction_raw,
            "correction_ns": msg.correction_ns,
            "master_clock_id": msg.clock_id,
            "request_clock_id": msg.request_clock_id,
            "request_port": msg.request_port,
            "stale_ignored": rec.stale_ignored,
            "hex": msg.raw.hex(),
        })

    # ---------------------------------------------- TC 南向: 收从钟 Delay_Req
    def on_tc_south_datagram(self, path_id: str, data: bytes, addr: tuple) -> None:
        recv_perf = perf_now()
        recv_wall_ns = wall_ns()
        try:
            msg = parse_message(data)
        except PtpError as exc:
            self.store.add_event("reverse-parse-error", f"TC 南向 {path_id} 解析失败: {exc}", length=len(data))
            return
        if msg.message_type != MSG_DELAY_REQ:
            self.store.add_event("tc-south-unexpected", f"TC 南向 {path_id} 收到非 Delay_Req: {msg.message_type_name}")
            return
        key = msg.key
        key_str = str(key)
        self.stats["tc_delay_req_received"] += 1

        existing = self.tc_pending[path_id].get(key_str)
        if existing is not None and not existing.finished:
            if existing.requester_addr == addr:
                # 同一请求方(同 UDP 通道)在超时后用原标识/原序号重试:
                # 上一轮归档(保留 requester/residence 供迟到旧回包匹配), 开启新一轮。
                self._archive(path_id, key_str)
                self.store.add_event(
                    "tc-retry",
                    f"TC {path_id} 收到请求方 {addr[0]}:{addr[1]} 的同键重试 {key_str}, "
                    f"上一轮 attempt={existing.attempt} 归档等待迟到旧回包",
                    path_id=path_id, key=key_str, peer=f"{addr[0]}:{addr[1]}",
                )
            else:
                # 同路同号尚未结束且来自不同请求方: 拒绝新请求(不向北转发, 不覆盖回包通道)
                self.stats["tc_delay_req_rejected"] += 1
                self.store.add_event(
                    "tc-reject",
                    f"TC {path_id} 拒绝在途重复 Delay_Req {key_str} attempt={existing.attempt}"
                    f"(同路同号未结束且请求方不同: 现 {existing.requester_addr} vs 新 {addr})",
                    path_id=path_id, key=key_str, peer=f"{addr[0]}:{addr[1]}",
                )
                return

        attempt = self._tc_attempt(path_id, key_str)
        entry = TcPendingEntry(
            path_id=path_id, key=key, attempt=attempt, requester_addr=addr,
            ingress_perf_ns=recv_perf, ingress_wall_ns=recv_wall_ns, ingress_wall=wall_now(),
        )
        self.tc_pending[path_id][key_str] = entry
        self.stats["tc_delay_req_forwarded"] += 1

        sk = self.sockets[path_id]
        assert sk.tc_north_transport is not None and sk.master_actual is not None
        # 入站 -> 发往主钟的驻留: sendto 前打戳
        t_out = perf_now()
        sk.tc_north_transport.sendto(data, (sk.cfg.bind_host, sk.master_actual))
        entry.egress_perf_ns = t_out
        entry.egress_wall = wall_now()
        entry.residence_ns = t_out - entry.ingress_perf_ns
        self.store.add_event(
            "tc-north-delay-req",
            f"TC {path_id} 北向转发 Delay_Req {key_str} attempt={attempt} -> 主钟; "
            f"入站到发往主钟驻留 {entry.residence_ns} ns",
            path_id=path_id, key=key_str, attempt=attempt,
            residence_ns=entry.residence_ns, peer=f"{addr[0]}:{addr[1]}",
        )

    def _tc_attempt(self, path_id: str, key_str: str) -> int:
        n = 1
        for kid, entry in self.tc_history[path_id]:
            if kid == key_str:
                n = max(n, entry.attempt + 1)
        cur = self.tc_pending[path_id].get(key_str)
        if cur is not None:
            n = max(n, cur.attempt + 1)
        return n

    # --------------------------------------------- TC 北向: 收主钟 Delay_Resp
    def on_tc_north_datagram(self, path_id: str, data: bytes, addr: tuple) -> None:
        try:
            msg = parse_message(data)
        except PtpError as exc:
            self.store.add_event("reverse-parse-error", f"TC 北向 {path_id} 解析失败: {exc}", length=len(data))
            return
        if msg.message_type != MSG_DELAY_RESP:
            self.store.add_event("tc-north-unexpected", f"TC 北向 {path_id} 收到非 Delay_Resp: {msg.message_type_name}")
            return
        key_str = str(PairKey(msg.domain, msg.request_clock_id or msg.clock_id,
                              msg.request_port or msg.source_port, msg.sequence_id))
        self.stats["tc_delay_resp_received"] += 1

        entry = self.tc_pending[path_id].get(key_str)
        stale = False
        if entry is None or entry.finished:
            # 迟到的旧回包: 从历史里找回原请求方地址与驻留, 仍转发给发起从钟(由从钟判新旧)
            hist = self._history_find(path_id, key_str)
            if hist is None:
                self.stats["tc_unsolicited_resp"] += 1
                self.store.add_event(
                    "tc-unsolicited", f"TC {path_id} 收到无任何请求记录的 Delay_Resp {key_str}, 丢弃",
                    path_id=path_id, key=key_str,
                )
                return
            entry = hist
            stale = True
            entry.stale_resp_forwarded += 1
            self.stats["tc_stale_resp_forwarded"] += 1

        # 把这次 Delay_Req 的驻留(2^-16 ns 定点)加到 Delay_Resp 原 correctionField
        residence_ns = entry.residence_ns or 0
        new_raw = msg.correction_raw + residence_ns * CORRECTION_SCALE
        patched = patch_correction(msg.raw, new_raw)

        sk = self.sockets[path_id]
        assert sk.tc_south_transport is not None
        sk.tc_south_transport.sendto(patched, entry.requester_addr)  # 只回送发起的从钟
        if stale:
            self.store.add_event(
                "tc-south-stale-resp",
                f"TC {path_id} 转发迟到的旧 Delay_Resp {key_str}(attempt={entry.attempt}) 给发起从钟; "
                f"补入驻留 {residence_ns} ns, 由从钟判定是否陈旧",
                path_id=path_id, key=key_str, attempt=entry.attempt,
                residence_ns=residence_ns, correction_after_ns=round(new_raw / CORRECTION_SCALE, 6),
            )
        else:
            entry.forwarded_resp = True
            entry.finished = True
            entry.finished_wall = wall_now()
            self._archive(path_id, key_str)
            self.stats["tc_delay_resp_forwarded"] += 1
            self.store.add_event(
                "tc-south-delay-resp",
                f"TC {path_id} 南向回送 Delay_Resp {key_str} attempt={entry.attempt} 给发起从钟 "
                f"{entry.requester_addr[0]}:{entry.requester_addr[1]}; 原修正 {msg.correction_ns:.3f}ns + "
                f"驻留 {residence_ns}ns -> 新修正 {new_raw / CORRECTION_SCALE:.3f}ns",
                path_id=path_id, key=key_str, attempt=entry.attempt,
                requester=f"{entry.requester_addr[0]}:{entry.requester_addr[1]}",
                residence_ns=residence_ns, correction_after_ns=round(new_raw / CORRECTION_SCALE, 6),
            )

    def _history_find(self, path_id: str, key_str: str) -> Optional[TcPendingEntry]:
        found: Optional[TcPendingEntry] = None
        for kid, entry in self.tc_history[path_id]:
            if kid == key_str:
                found = entry  # 取最近一轮
        return found

    def _archive(self, path_id: str, key_str: str) -> None:
        entry = self.tc_pending[path_id].pop(key_str, None)
        if entry is not None:
            self.tc_history[path_id].append((key_str, entry))

    # ------------------------------------------------------------- 主钟
    def on_master_datagram(self, path_id: str, data: bytes, addr: tuple) -> None:
        recv_wall_ns = wall_ns()
        try:
            msg = parse_message(data)
        except PtpError as exc:
            self.store.add_event("reverse-parse-error", f"主钟 {path_id} 解析失败: {exc}", length=len(data))
            return
        if msg.message_type != MSG_DELAY_REQ:
            self.store.add_event("master-unexpected", f"主钟 {path_id} 收到非 Delay_Req: {msg.message_type_name}")
            return
        key_str = str(msg.key)
        self.stats["master_delay_req_received"] += 1
        plan = self.master_plans.get(key_str)
        if plan is not None:
            delay_ms = plan.reply_delay_ms
            plan.hits += 1
            self.stats["master_plan_hits"] += 1
        else:
            delay_ms = self.settings.reverse_master_default_delay_ms
        task = self.loop.create_task(
            self._master_reply(path_id, msg, addr, recv_wall_ns, delay_ms, key_str)
        )
        self.master_tasks.add(task)
        task.add_done_callback(self.master_tasks.discard)
        self.store.add_event(
            "master-delay-req",
            f"主钟 {path_id} 实收 Delay_Req {key_str}, 实收时刻 {recv_wall_ns}; "
            f"延迟 {delay_ms:.3f}ms 后回 Delay_Resp",
            path_id=path_id, key=key_str, receive_wall_ns=recv_wall_ns, reply_delay_ms=delay_ms,
        )

    async def _master_reply(
        self, path_id: str, msg: Any, tc_addr: tuple, recv_wall_ns: int,
        delay_ms: float, key_str: str,
    ) -> None:
        try:
            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000.0)
            sec, nanos = wall_ns_to_seconds_nanos(recv_wall_ns)  # 用实收时刻, 不是回包时刻
            frame = build_delay_resp(
                domain=msg.domain,
                sequence_id=msg.sequence_id,
                clock_id=MASTER_CLOCK_ID,
                source_port=MASTER_SOURCE_PORT,
                receive_seconds=sec,
                receive_nanos=nanos,
                request_clock_id=clock_id_from_hex(msg.clock_id),
                request_port=msg.source_port,
                correction_raw=0,  # 主钟不补驻留; TC 在转发时累加
            )
            sk = self.sockets[path_id]
            assert sk.master_transport is not None
            # 沿请求的 UDP 通道回包: 发给发来该 Delay_Req 的 TC 北向地址
            sk.master_transport.sendto(frame, tc_addr)
            self.stats["master_delay_resp_sent"] += 1
            self.store.add_event(
                "master-delay-resp",
                f"主钟 {path_id} 发出 Delay_Resp {key_str} -> TC {tc_addr[0]}:{tc_addr[1]}; "
                f"receiveTimestamp={recv_wall_ns}(实收时刻), 实际延后 {delay_ms:.3f}ms",
                path_id=path_id, key=key_str, receive_timestamp_ns=recv_wall_ns,
                reply_delay_ms=delay_ms, peer=f"{tc_addr[0]}:{tc_addr[1]}",
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - 防御
            self.store.add_event("master-error", f"主钟 {path_id} 回包失败 {key_str}: {exc}", key=key_str)

    # ------------------------------------------------------------- 观测
    def list_records(self, limit: int = 100, path_id: Optional[str] = None,
                     sequence_id: Optional[int] = None, status: Optional[str] = None) -> list[ProbeRecord]:
        items = list(self.records)
        if path_id:
            items = [r for r in items if r.path_id == path_id]
        if sequence_id is not None:
            items = [r for r in items if r.sequence_id == sequence_id]
        if status:
            items = [r for r in items if r.status == status]
        items.reverse()
        return items[:limit]

    def tc_status(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for pid in self.sockets:
            pending = [
                {
                    "key": k,
                    "attempt": e.attempt,
                    "requester": f"{e.requester_addr[0]}:{e.requester_addr[1]}",
                    "ingress_wall": e.ingress_wall,
                    "residence_ns": e.residence_ns,
                    "stale_resp_forwarded": e.stale_resp_forwarded,
                }
                for k, e in self.tc_pending[pid].items()
            ]
            out[pid] = {
                "in_flight": pending,
                "history_size": len(self.tc_history[pid]),
            }
        return out
