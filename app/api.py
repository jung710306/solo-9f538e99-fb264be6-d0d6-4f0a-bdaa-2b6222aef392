"""FastAPI 入口: PTPv2 双步透明时钟演练的控制/观测 API + 简易仪表盘。

启动: uvicorn app.api:app --host 0.0.0.0 --port 8000
文档: http://127.0.0.1:8000/docs
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from .config import Settings
from .engine import TransparentClock

STATIC_INDEX = Path(__file__).parent / "static" / "index.html"


class BurstRequest(BaseModel):
    order: str = Field("sync-first", description="入包顺序: sync-first 正常; follow-first 调换为 Follow_Up 先到")
    gap_ms: float = Field(30.0, ge=0, le=10000, description="同对两帧之间的发送间隔 ms")
    count: int = Field(1, ge=1, le=50, description="连发多少对(序号自动递增)")
    sequence_id: Optional[int] = Field(None, ge=0, le=65535, description="指定起始序号; 缺省由引擎自增")
    domain: int = Field(0, ge=0, le=255)
    source_clock_id: str = Field("020000fffe000001", description="GM 的 8 字节 ClockIdentity, 16 位十六进制")
    source_port: int = Field(1, ge=1, le=65535)
    correction_ns: float = Field(0.0, description="Follow_Up 携带的原始修正值(ns), 演练上游级联修正")
    origin_seconds: Optional[int] = Field(None, ge=0)
    origin_nanos: int = Field(0, ge=0, le=999_999_999)
    burst_gap_ms: float = Field(150.0, ge=0, le=10000)


class SingleFrameRequest(BaseModel):
    sequence_id: Optional[int] = Field(None, ge=0, le=65535)
    domain: int = Field(0, ge=0, le=255)
    source_clock_id: str = "020000fffe000001"
    source_port: int = Field(1, ge=1, le=65535)
    correction_ns: float = 0.0


class ReorderRequest(BaseModel):
    """调换入包顺序: 先发 Follow_Up, 再发 Sync。"""

    gap_ms: float = Field(80.0, ge=0, le=10000)
    sequence_id: Optional[int] = Field(None, ge=0, le=65535)
    domain: int = 0
    source_clock_id: str = "020000fffe000001"
    source_port: int = 1
    correction_ns: float = 0.0


class PathControlRequest(BaseModel):
    held: Optional[bool] = Field(None, description="true=暂缓该出口(队列积压); false=恢复")
    delay_ms: Optional[float] = Field(None, ge=0, le=60000, description="本口人为转发延迟 ms, 计入驻留")


class HoldRequest(BaseModel):
    held: bool = True


class DelayRequest(BaseModel):
    delay_ms: float = Field(ge=0, le=60000)


class ConfigRequest(BaseModel):
    pair_timeout_s: Optional[float] = Field(None, ge=0.1, le=60)
    timeout_action: Optional[str] = Field(None, pattern="^(drop|forward-raw)$")


class HexFramesRequest(BaseModel):
    frames_hex: list[str] = Field(..., description="按发送顺序排列的原始 PTP 帧十六进制串")
    gap_ms: float = Field(20.0, ge=0, le=10000)


class ReverseProbeRequest(BaseModel):
    """从钟反向测距请求: 选一路, 填序号、超时和主钟本次回包延迟。"""

    path_id: str = Field(..., pattern="^(path-a|path-b)$", description="选择 A/B 哪一路出口")
    sequence_id: int = Field(..., ge=0, le=65535, description="Delay_Req 序号 sequenceId")
    timeout_s: float = Field(1.0, ge=0.05, le=30.0, description="从钟等待 Delay_Resp 的超时秒数")
    domain: int = Field(0, ge=0, le=255, description="时钟域 domainNumber")
    clock_id: str = Field("020000fffe000002", description="请求方从钟 ClockIdentity, 16 位十六进制")
    source_port: int = Field(1, ge=1, le=65535, description="请求方从钟 sourcePortNumber")
    master_reply_delay_ms: Optional[float] = Field(
        None, ge=0, le=60000,
        description="样例主钟本次回包延迟 ms(按 请求键 登记); 留空沿用已登记计划或全局默认",
    )


class MasterPlanRequest(BaseModel):
    domain: int = Field(0, ge=0, le=255)
    clock_id: str = Field("020000fffe000002")
    source_port: int = Field(1, ge=1, le=65535)
    sequence_id: int = Field(..., ge=0, le=65535)
    reply_delay_ms: float = Field(..., ge=0, le=60000)


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    settings = settings or Settings.load()
    engine = TransparentClock(settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await engine.start()
        try:
            yield
        finally:
            await engine.stop()

    app = FastAPI(
        title="PTPv2 双步透明时钟演练台",
        description=(
            "两路软件交换机(PTP TC)驻留时间核对演练。\n\n"
            "**正向链路**: 真实本地 UDP 收发 Sync / Follow_Up(PTPv2 线格式, 34B 头 + 10B 时间戳)\n"
            "- 按 **时钟域 + 源端口标识 + 序号** 配对; Follow_Up 可先到; 超时记录缺失\n"
            "- 每路出口先 Sync 后 Follow_Up; 本路 Sync 入站→发出的驻留加到 Follow_Up 原修正值\n\n"
            "**反向测距链路(Delay_Req/Delay_Resp)**: `POST /api/reverse/probe`\n"
            "- 样例从钟沿所选出口经本地 UDP 发 Delay_Req(0x1), TC 反向转给样例主钟\n"
            "- 主钟用实收时刻填 Delay_Resp(0x9) 的 receiveTimestamp, 沿请求 UDP 通道回包\n"
            "- TC 把 Delay_Req 入站→发往主钟的驻留按 2^-16ns 定点加到 Delay_Resp 原修正值, 只回发起从钟\n"
            "- 同路同号在途拒绝新请求(409); 两路可同域/同标识/同序号同时探测; 超时可原标识重试, 旧回包判陈旧丢弃"
        ),
        version="1.1.0",
        lifespan=lifespan,
    )
    app.state.engine = engine

    # ------------------------------------------------------------ pages
    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    async def dashboard() -> str:
        if STATIC_INDEX.exists():
            return HTMLResponse(STATIC_INDEX.read_text(encoding="utf-8"))
        return HTMLResponse("<h1>PTP TC Drill</h1><p>仪表盘缺失, 请访问 <a href='/docs'>/docs</a></p>")

    @app.get("/healthz", tags=["系统"])
    async def healthz() -> dict[str, Any]:
        return {
            "status": "ok",
            "engine_started": engine._loop is not None,
            "service": "ptp-tc-drill",
            "version": app.version,
            "stats": engine.store.stats,
            "reverse_stats": engine.reverse.stats,
        }

    # ------------------------------------------------------------ config
    @app.get("/api/config", tags=["配置"])
    async def get_config() -> dict[str, Any]:
        s = engine.settings
        return {
            "http_port": s.http_port,
            "ingress_bind": s.ingress_bind,
            "ingress_port": s.ingress_port,
            "ingress_target_host": s.ingress_target_host,
            "pair_timeout_s": s.pair_timeout_s,
            "timeout_action": s.timeout_action,
            "event_log_path": s.event_log_path,
            "paths": [rt.status_dict() for rt in engine.paths.values()],
        }

    @app.put("/api/config", tags=["配置"])
    async def put_config(body: ConfigRequest) -> dict[str, Any]:
        changed: dict[str, Any] = {}
        if body.pair_timeout_s is not None:
            changed["pair_timeout_s"] = engine.update_pair_timeout(body.pair_timeout_s)
        if body.timeout_action is not None:
            engine.settings.timeout_action = body.timeout_action  # type: ignore[attr-defined]
            changed["timeout_action"] = body.timeout_action
            engine.store.add_event("config", f"配对超时动作改为 {body.timeout_action}")
        return {"ok": True, "changed": changed, "config": await get_config()}

    # ------------------------------------------------------------ paths
    @app.get("/api/paths", tags=["两路出口"])
    async def list_paths() -> dict[str, Any]:
        return {"paths": [rt.status_dict() for rt in engine.paths.values()]}

    @app.post("/api/paths/{path_id}/hold", tags=["两路出口"])
    async def hold_path(path_id: str, body: Optional[HoldRequest] = None) -> dict[str, Any]:
        held = True if body is None else body.held
        try:
            rt = engine.set_held(path_id, held)
        except KeyError:
            raise HTTPException(404, f"未知出口路径: {path_id}; 可用: {list(engine.paths)}")
        return {"ok": True, "path": rt.status_dict()}

    @app.post("/api/paths/{path_id}/resume", tags=["两路出口"])
    async def resume_path(path_id: str) -> dict[str, Any]:
        try:
            rt = engine.set_held(path_id, False)
        except KeyError:
            raise HTTPException(404, f"未知出口路径: {path_id}")
        return {"ok": True, "path": rt.status_dict()}

    @app.post("/api/paths/{path_id}/delay", tags=["两路出口"])
    async def delay_path(path_id: str, body: DelayRequest) -> dict[str, Any]:
        try:
            rt = engine.set_delay_ms(path_id, body.delay_ms)
        except KeyError:
            raise HTTPException(404, f"未知出口路径: {path_id}")
        return {"ok": True, "path": rt.status_dict()}

    @app.post("/api/paths/{path_id}/control", tags=["两路出口"])
    async def control_path(path_id: str, body: PathControlRequest) -> dict[str, Any]:
        try:
            rt = engine._require_path(path_id)
            if body.held is not None:
                engine.set_held(path_id, body.held)
                rt = engine._require_path(path_id)
            if body.delay_ms is not None:
                engine.set_delay_ms(path_id, body.delay_ms)
                rt = engine._require_path(path_id)
        except KeyError:
            raise HTTPException(404, f"未知出口路径: {path_id}; 可用: {list(engine.paths)}")
        return {"ok": True, "path": rt.status_dict()}

    @app.get("/api/paths/{path_id}/captured", tags=["两路实收报文"])
    async def path_captured(
        path_id: str,
        limit: int = Query(100, ge=1, le=1000),
        sequence_id: Optional[int] = Query(None, ge=0, le=65535),
    ) -> dict[str, Any]:
        if path_id not in engine.paths:
            raise HTTPException(404, f"未知出口路径: {path_id}; 可用: {list(engine.paths)}")
        items = engine.store.list_captured(path_id, limit=limit, sequence_id=sequence_id)
        return {
            "path_id": path_id,
            "count_returned": len(items),
            "total_buffered": len(engine.store.captured[path_id]),
            "packets": [c.to_dict() for c in items],
        }

    # ------------------------------------------------------------ pairs
    @app.get("/api/pairs", tags=["配对与驻留"])
    async def list_pairs(
        limit: int = Query(100, ge=1, le=2000),
        status: Optional[str] = Query(None, pattern="^(pending|awaiting-follow|awaiting-sync|paired|timeout)$"),
    ) -> dict[str, Any]:
        recs = engine.store.list_pairs(limit=limit, status=status)
        return {"count": len(recs), "pairs": [r.to_dict() for r in recs]}

    @app.get("/api/pair", tags=["配对与驻留"])
    async def get_pair(
        domain: int = 0,
        source_clock_id: str = "020000fffe000001",
        source_port: int = 1,
        sequence_id: int = Query(..., ge=0, le=65535),
    ) -> dict[str, Any]:
        from .ptp import PairKey

        key = PairKey(domain, source_clock_id.strip().replace(":", "").lower(), source_port, sequence_id)
        rec = engine.store.get_pair(key)
        if rec is None:
            raise HTTPException(404, f"未找到配对记录: {key}")
        return rec.to_dict()

    @app.get("/api/residence", tags=["配对与驻留"])
    async def residence(limit: int = Query(50, ge=1, le=500)) -> dict[str, Any]:
        """扁表: 每个配对键 × 每条路径一行, 直接回答'两路各补了多少驻留'。"""
        rows: list[dict[str, Any]] = []
        for rec in engine.store.list_pairs(limit=limit):
            for pr in rec.paths.values():
                rows.append({
                    "key": str(rec.key),
                    "domain": rec.key.domain,
                    "source_clock_id": rec.key.clock_id,
                    "source_port": rec.key.source_port,
                    "sequence_id": rec.key.sequence_id,
                    "order": rec.order,
                    "status": rec.status,
                    "missing": rec.missing,
                    **pr.to_dict(),
                })
        return {"rows": rows, "count": len(rows)}

    @app.get("/api/events", tags=["运行事件"])
    async def list_events(limit: int = Query(100, ge=1, le=500), kind: Optional[str] = None) -> dict[str, Any]:
        evs = list(engine.store.events)
        if kind:
            evs = [e for e in evs if e.kind == kind]
        evs.reverse()
        return {"count": len(evs[:limit]), "events": [e.to_dict() for e in evs[:limit]]}

    @app.get("/api/stats", tags=["系统"])
    async def stats() -> dict[str, Any]:
        return {"stats": engine.store.stats, "paths": [rt.status_dict() for rt in engine.paths.values()]}

    @app.post("/api/reset", tags=["演练控制"])
    async def reset_runtime() -> dict[str, Any]:
        engine.reset_runtime()
        return {"ok": True, "message": "运行记录、缓存队列与计数已清空(保留 hold/delay/超时配置)"}

    # ------------------------------------------------------------ drill injection
    @app.post("/api/drill/burst", tags=["演练注入(经UDP)"])
    async def drill_burst(body: BurstRequest) -> dict[str, Any]:
        try:
            results = await engine.inject_burst(
                order=body.order,
                gap_ms=body.gap_ms,
                count=body.count,
                sequence_id=body.sequence_id,
                domain=body.domain,
                source_clock_id=body.source_clock_id,
                source_port=body.source_port,
                correction_ns=body.correction_ns,
                origin_seconds=body.origin_seconds,
                origin_nanos=body.origin_nanos,
                burst_gap_ms=body.burst_gap_ms,
            )
        except ValueError as exc:
            raise HTTPException(400, str(exc))
        return {"ok": True, "injected": results,
                "hint": "报文已通过本地 UDP 发往入站口; 用 GET /api/pairs 与 /api/residence 查看结果"}

    @app.post("/api/drill/reorder", tags=["演练注入(经UDP)"])
    async def drill_reorder(body: ReorderRequest) -> dict[str, Any]:
        """从 /docs 一键调换入包顺序: Follow_Up 先到、Sync 后到。"""
        results = await engine.inject_burst(
            order="follow-first",
            gap_ms=body.gap_ms,
            count=1,
            sequence_id=body.sequence_id,
            domain=body.domain,
            source_clock_id=body.source_clock_id,
            source_port=body.source_port,
            correction_ns=body.correction_ns,
        )
        return {"ok": True, "reordered": True, "injected": results,
                "hint": "入站顺序已调换为 Follow_Up -> Sync; 引擎应缓存 Follow 并在 Sync 到达后配对"}

    @app.post("/api/drill/sync-only", tags=["演练注入(经UDP)"])
    async def drill_sync_only(body: SingleFrameRequest) -> dict[str, Any]:
        result = await engine.inject_single("sync", **body.model_dump())
        return {"ok": True, "injected": result, "hint": "只发 Sync: 两路会先发出 Sync, 随后配对超时记录缺失 Follow_Up"}

    @app.post("/api/drill/follow-only", tags=["演练注入(经UDP)"])
    async def drill_follow_only(body: SingleFrameRequest) -> dict[str, Any]:
        result = await engine.inject_single("follow", **body.model_dump())
        return {"ok": True, "injected": result, "hint": "只发 Follow_Up(且先于 Sync): 缓存等待, 超时记录缺失 Sync"}

    @app.post("/api/drill/send-hex", tags=["演练注入(经UDP)"])
    async def drill_send_hex(body: HexFramesRequest) -> dict[str, Any]:
        try:
            sent = await engine.send_hex_frames(body.frames_hex, gap_ms=body.gap_ms)
        except ValueError as exc:
            raise HTTPException(400, f"HEX 解析失败: {exc}")
        return {"ok": True, "sent": sent}

    # ------------------------------------------- 反向测距 Delay_Req/Delay_Resp
    @app.post("/api/reverse/probe", tags=["反向测距(Delay链路)"])
    async def reverse_probe(body: ReverseProbeRequest) -> dict[str, Any]:
        """样例从钟沿所选出口经本地 UDP 发 Delay_Req, 等待 Delay_Resp 或超时。

        - 同路同号在途时返回 409; 两路可用相同域/标识/序号同时探测。
        - 超时返回 status=timeout(HTTP 200), 可立即用原标识/序号重试;
          迟到的旧回包由从钟按主钟 receiveTimestamp 判陈旧并丢弃, 不计入新探测。
        """
        try:
            rec = await engine.reverse.probe(
                path_id=body.path_id,
                domain=body.domain,
                clock_id_hex=body.clock_id,
                source_port=body.source_port,
                sequence_id=body.sequence_id,
                timeout_s=body.timeout_s,
                master_reply_delay_ms=body.master_reply_delay_ms,
            )
        except KeyError as exc:
            raise HTTPException(404, str(exc))
        except ValueError as exc:
            raise HTTPException(400, str(exc))
        if rec.status == "conflict":
            return JSONResponse(status_code=409, content={"ok": False, "probe": rec.to_dict()})
        return {
            "ok": rec.status == "ok",
            "probe": rec.to_dict(),
            "hint": (
                "按时实收 Delay_Resp; correction 即 TC 补入的 Delay_Req 驻留(2^-16ns 定点)"
                if rec.status == "ok" else
                "超时未收到本轮回包; 可用相同 path/domain/clock_id/source_port/sequence_id 立即重试"
            ),
        }

    @app.get("/api/reverse/probes", tags=["反向测距(Delay链路)"])
    async def reverse_probes(
        limit: int = Query(100, ge=1, le=1000),
        path_id: Optional[str] = Query(None, pattern="^(path-a|path-b)$"),
        sequence_id: Optional[int] = Query(None, ge=0, le=65535),
        status: Optional[str] = Query(None, pattern="^(ok|timeout|conflict|error|running)$"),
    ) -> dict[str, Any]:
        recs = engine.reverse.list_records(
            limit=limit, path_id=path_id, sequence_id=sequence_id, status=status
        )
        return {"count": len(recs), "probes": [r.to_dict() for r in recs]}

    @app.get("/api/reverse/tc", tags=["反向测距(Delay链路)"])
    async def reverse_tc() -> dict[str, Any]:
        """TC 反向链路视图: 每路在途 Delay_Req(含发起方 UDP 地址、驻留)与历史数量。"""
        return {"endpoints": engine.reverse.endpoint_info(), "tc": engine.reverse.tc_status()}

    @app.get("/api/reverse/stats", tags=["反向测距(Delay链路)"])
    async def reverse_stats() -> dict[str, Any]:
        return {"stats": engine.reverse.stats, "master_plans": engine.reverse.list_plans()}

    @app.post("/api/reverse/master-plan", tags=["反向测距(Delay链路)"])
    async def reverse_master_plan(body: MasterPlanRequest) -> dict[str, Any]:
        """单独登记主钟对某请求键的本次回包延迟(不必先发探测)。"""
        from .ptp import PairKey

        key = PairKey(body.domain, body.clock_id.strip().replace(":", "").lower(),
                      body.source_port, body.sequence_id)
        entry = engine.reverse.plan_master_delay(str(key), body.reply_delay_ms)
        return {"ok": True, "plan": entry.to_dict()}

    @app.exception_handler(KeyError)
    async def _key_error_handler(_request, exc: KeyError) -> JSONResponse:  # pragma: no cover
        return JSONResponse(status_code=404, content={"detail": str(exc)})

    return app


app = create_app()
