#!/usr/bin/env python3
"""反向测距链路(Delay_Req/Delay_Resp)端到端场景核验。

对正在运行的 FastAPI 演练台执行:
  R1 单路基本探测   : 核对实收 Delay_Resp、主钟 receiveTimestamp、TC 驻留修正定点链
  R2 两路同号并发   : 同 domain/clock/port/sequenceId 同时打 A/B 两路, 互不影响
  R3 同路同号在途冲突: 在途重复请求返回 409
  R4 同路并发不同号 : 三个序号并发, 全部 ok 且无冲突
  R5 超时重试+陈旧回包: 第一轮超时, 原标识重试成功; 制造"旧回包先于新回包到达",
                      核对从钟丢弃旧回包(slave_stale_ignored>=1), 新探测不被污染
  R6 TC 视图/统计/重置: 在途条目、计数、reset 清空

只用标准库; 任一断言失败退出码 1。

用法:
  python scripts/run_reverse_scenarios.py --base-url http://127.0.0.1:8000 \
      --report data/reverse-verify-report.json
"""

from __future__ import annotations

import argparse
import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Optional

REPO_ROOT = Path(__file__).resolve().parent.parent


class ReverseCheckRunner:
    def __init__(self, base_url: str, report_path: Path):
        self.base_url = base_url.rstrip("/")
        self.report_path = report_path
        self.checks: list[dict[str, Any]] = []
        self.scenarios: dict[str, Any] = {}

    # ------------------------------------------------------------ http
    def request(self, method: str, path: str, body: Optional[dict] = None,
                timeout: float = 15) -> tuple[int, Any]:
        url = self.base_url + path
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            payload = exc.read().decode("utf-8", "replace")
            try:
                return exc.code, json.loads(payload)
            except json.JSONDecodeError:
                return exc.code, {"detail": payload}

    def get(self, path: str) -> Any:
        return self.request("GET", path)[1]

    def check(self, name: str, ok: bool, detail: str = "", **metrics: Any) -> bool:
        rec = {"name": name, "ok": bool(ok), "detail": detail, "metrics": metrics}
        self.checks.append(rec)
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
        if metrics:
            print(f"         metrics: {json.dumps(metrics, ensure_ascii=False)}")
        return bool(ok)

    def wait_until(self, pred: Callable[[], bool], timeout: float = 8.0, interval: float = 0.1) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                if pred():
                    return True
            except Exception:
                pass
            time.sleep(interval)
        try:
            return pred()
        except Exception:
            return False

    def wait_health(self, timeout: float = 30.0) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                if self.get("/healthz").get("status") == "ok":
                    return True
            except Exception:
                time.sleep(0.5)
        return False

    def probe(self, **kw: Any) -> tuple[int, dict[str, Any]]:
        return self.request("POST", "/api/reverse/probe", kw, timeout=kw.get("timeout_s", 1.0) + 15)

    # ------------------------------------------------------------ scenarios
    def run(self) -> int:
        print(f"== 反向测距核验目标: {self.base_url} ==")
        if not self.wait_health():
            print("服务健康检查失败, 请先启动: docker compose up --build")
            return 2
        self.request("POST", "/api/reset")
        time.sleep(0.2)

        self.scenarios["R1_basic_probe"] = self.r1_basic()
        self.scenarios["R2_two_paths_same_seq"] = self.r2_two_paths()
        self.scenarios["R3_in_flight_conflict"] = self.r3_conflict()
        self.scenarios["R4_concurrent_diff_seq"] = self.r4_concurrent()
        self.scenarios["R5_timeout_retry_stale"] = self.r5_timeout_retry()
        self.scenarios["R6_tc_view_stats_reset"] = self.r6_view_reset()

        self.write_report()
        failed = [c for c in self.checks if not c["ok"]]
        print(f"\n== 汇总: {len(self.checks) - len(failed)}/{len(self.checks)} 项断言通过 ==")
        if failed:
            for c in failed:
                print(f"  FAIL: {c['name']} -- {c['detail']}")
            return 1
        print("反向链路全部核验通过。报告: " + str(self.report_path))
        return 0

    def r1_basic(self) -> dict:
        print("\n== R1 单路基本探测: path-a seq=5101, 主钟延迟 15ms ==")
        code, r = self.probe(path_id="path-a", sequence_id=5101, timeout_s=2.0,
                             master_reply_delay_ms=15.0)
        p = r["probe"]
        self.check("R1 HTTP 200 且 status=ok", code == 200 and p["status"] == "ok",
                   f"code={code}, status={p['status']}, note={p.get('note')}")
        self.check("R1 主钟 receiveTimestamp 已回填且落在探测窗口内",
                   p.get("receive_timestamp_ns") is not None
                   and p["sent_wall_ns"] - 5_000_000 <= p["receive_timestamp_ns"]
                   <= p["sent_wall_ns"] + int(p["elapsed_ms"] * 1e6),
                   f"recv_ts={p.get('receive_timestamp_ns')}, sent={p['sent_wall_ns']}")
        self.check("R1 Delay_Resp 来自主钟身份且 requestingPortIdentity 指回本从钟",
                   p.get("master_clock_id") == "020000fffe000001"
                   and p.get("request_clock_id") == "020000fffe000002"
                   and p.get("request_port") == 1)
        self.check("R1 TC 驻留修正为正且量级合理(0<x<100ms)",
                   p.get("residence_ns") is not None and 0 < p["residence_ns"] < 100_000_000,
                   f"residence={p.get('residence_ns')} ns")
        self.check("R1 帧长 54B(34 头+10 时间戳+10 请求标识)",
                   p.get("hex_frame") and len(bytes.fromhex(p["hex_frame"])) == 54)
        return {"seq": 5101, "probe": p}

    def r2_two_paths(self) -> dict:
        print("\n== R2 两路同域/同标识/同序号同时探测: seq=5202 ==")
        # 用线程并发两个 HTTP 请求(标准库, 不引入第三方)
        import concurrent.futures
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
            futs = [
                ex.submit(self.probe, path_id="path-a", sequence_id=5202, timeout_s=2.0,
                          master_reply_delay_ms=12.0),
                ex.submit(self.probe, path_id="path-b", sequence_id=5202, timeout_s=2.0,
                          master_reply_delay_ms=12.0),
            ]
            results = [f.result() for f in futs]
        ok_all = all(code == 200 and r["probe"]["status"] == "ok" for code, r in results)
        self.check("R2 两路同号并发均 200/ok", ok_all,
                   str([(c, r["probe"]["status"]) for c, r in results]))
        stats = self.get("/api/reverse/stats")["stats"]
        self.check("R2 并发期间无在途冲突/拒绝",
                   stats["slave_conflict"] == 0 and stats["tc_delay_req_rejected"] == 0,
                   f"conflict={stats['slave_conflict']}, rejected={stats['tc_delay_req_rejected']}")
        probes = self.get("/api/reverse/probes?sequence_id=5202")["probes"]
        paths_seen = sorted({p["path_id"] for p in probes if p["sequence_id"] == 5202})
        self.check("R2 两路各留一条 seq=5202 探测记录", paths_seen == ["path-a", "path-b"],
                   f"paths={paths_seen}")
        return {"seq": 5202, "results": [r["probe"] for _, r in results]}

    def r3_conflict(self) -> dict:
        print("\n== R3 同路同号在途冲突: seq=5303, 主钟延迟 500ms ==")
        import concurrent.futures
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
            f1 = ex.submit(self.probe, path_id="path-a", sequence_id=5303, timeout_s=2.0,
                           master_reply_delay_ms=500.0)
            time.sleep(0.15)  # 确保第一个已在途
            code2, r2 = self.probe(path_id="path-a", sequence_id=5303, timeout_s=1.0,
                                   master_reply_delay_ms=10.0)
            code1, r1 = f1.result()
        self.check("R3 在途重复请求返回 409 且 status=conflict",
                   code2 == 409 and r2["probe"]["status"] == "conflict",
                   f"code={code2}, status={r2['probe']['status']}")
        self.check("R3 首个在途探测仍正常 ok", code1 == 200 and r1["probe"]["status"] == "ok",
                   f"code={code1}, status={r1['probe']['status']}")
        stats = self.get("/api/reverse/stats")["stats"]
        self.check("R3 从钟冲突计数 >=1", stats["slave_conflict"] >= 1,
                   f"slave_conflict={stats['slave_conflict']}")
        return {"seq": 5303, "first": r1["probe"], "dup": r2["probe"]}

    def r4_concurrent(self) -> dict:
        print("\n== R4 同路并发不同序号: path-b seq=5401/5402/5403 ==")
        import concurrent.futures
        stats_before = self.get("/api/reverse/stats")["stats"]
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
            futs = [
                ex.submit(self.probe, path_id="path-b", sequence_id=s, timeout_s=2.0,
                          master_reply_delay_ms=d)
                for s, d in ((5401, 10.0), (5402, 25.0), (5403, 40.0))
            ]
            results = [f.result() for f in futs]
        statuses = sorted((r["probe"]["sequence_id"], r["probe"]["status"]) for _, r in results)
        self.check("R4 三个不同序号并发全部 ok",
                   all(code == 200 and r["probe"]["status"] == "ok" for code, r in results),
                   str(statuses))
        stats_after = self.get("/api/reverse/stats")["stats"]
        self.check(
            "R4 本组并发不产生新冲突/拒绝(计数增量为 0)",
            stats_after["slave_conflict"] == stats_before["slave_conflict"]
            and stats_after["tc_delay_req_rejected"] == stats_before["tc_delay_req_rejected"],
            f"conflict {stats_before['slave_conflict']}->{stats_after['slave_conflict']}, "
            f"rejected {stats_before['tc_delay_req_rejected']}->{stats_after['tc_delay_req_rejected']}",
        )
        return {"statuses": statuses}

    def r5_timeout_retry(self) -> dict:
        print("\n== R5 超时重试 + 旧回包先于新回包: seq=5505 ==")
        stats_before = self.get("/api/reverse/stats")["stats"]
        # 第一轮: 主钟 600ms 回, 从钟 250ms 超时
        code1, r1 = self.probe(path_id="path-a", sequence_id=5505, timeout_s=0.25,
                               master_reply_delay_ms=600.0)
        p1 = r1["probe"]
        self.check("R5a 第一轮按时返回且 status=timeout", code1 == 200 and p1["status"] == "timeout",
                   f"code={code1}, status={p1['status']}, elapsed={p1.get('elapsed_ms')}ms")
        self.check("R5a 超时耗时接近 0.25s(200~400ms)",
                   p1.get("elapsed_ms") is not None and 200 <= p1["elapsed_ms"] <= 400,
                   f"elapsed={p1.get('elapsed_ms')}ms")

        # 立即原标识/原序号重试: 主钟 20ms 快速回 -> 新回包先到; 旧回包(600ms 点)后到
        code2, r2 = self.probe(path_id="path-a", sequence_id=5505, timeout_s=2.0,
                               master_reply_delay_ms=20.0)
        p2 = r2["probe"]
        self.check("R5b 重试 200/ok 且 attempt=2", code2 == 200 and p2["status"] == "ok"
                   and p2["attempt"] == 2, f"status={p2['status']}, attempt={p2['attempt']}")
        self.check("R5b 新探测 receiveTimestamp 不早于本轮请求时刻(未被旧回包污染)",
                   p2["receive_timestamp_ns"] >= p2["sent_wall_ns"] - 5_000_000,
                   f"recv={p2['receive_timestamp_ns']}, sent={p2['sent_wall_ns']}")

        # 等第一轮的迟到旧回包走完链路(600ms 点)
        def stale_grew() -> bool:
            s = self.get("/api/reverse/stats")["stats"]
            return s["slave_stale_ignored"] > stats_before["slave_stale_ignored"]
        got_stale = self.wait_until(stale_grew, timeout=3.0, interval=0.05)
        stats_after = self.get("/api/reverse/stats")["stats"]
        self.check("R5c 从钟丢弃至少一个迟到旧回包(slave_stale_ignored 增长)",
                   got_stale, f"before={stats_before['slave_stale_ignored']}, "
                              f"after={stats_after['slave_stale_ignored']}")
        self.check("R5c TC 转发过陈旧 Delay_Resp(tc_stale_resp_forwarded>=1)",
                   stats_after["tc_stale_resp_forwarded"] >= 1,
                   f"tc_stale_resp_forwarded={stats_after['tc_stale_resp_forwarded']}")
        events = self.get("/api/events?limit=300")["events"]
        kinds = {e["kind"] for e in events}
        self.check("R5c 事件流含 slave-timeout / slave-stale-drop / tc-south-stale-resp",
                   {"slave-timeout", "slave-stale-drop", "tc-south-stale-resp"} <= kinds,
                   f"kinds={sorted(kinds & {'slave-timeout','slave-stale-drop','tc-south-stale-resp'})}")
        return {"first": p1, "retry": p2, "stats_after": stats_after}

    def r6_view_reset(self) -> dict:
        print("\n== R6 TC 视图/统计/重置 ==")
        # 造一个在途条目
        import concurrent.futures
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
            fut = ex.submit(self.probe, path_id="path-b", sequence_id=5606, timeout_s=2.0,
                            master_reply_delay_ms=400.0)
            time.sleep(0.12)
            tc = self.get("/api/reverse/tc")
            inflight = tc["tc"]["path-b"]["in_flight"]
            self.check("R6a 在途 Delay_Req 出现在 TC 视图(含 requester/驻留)",
                       any(e["key"].endswith("seq5606") for e in inflight),
                       f"in_flight={inflight}")
            endpoints = tc["endpoints"]
            self.check("R6a 每路四个 UDP 端点已登记",
                       all(set(endpoints[pid]) == {"slave_south", "tc_south", "tc_north", "master_north"}
                           for pid in ("path-a", "path-b")))
            fut.result()
        stats = self.get("/api/reverse/stats")["stats"]
        self.check("R6b 统计计数自洽(收=转+拒)",
                   stats["tc_delay_req_received"] ==
                   stats["tc_delay_req_forwarded"] + stats["tc_delay_req_rejected"],
                   f"received={stats['tc_delay_req_received']}, forwarded={stats['tc_delay_req_forwarded']}, "
                   f"rejected={stats['tc_delay_req_rejected']}")
        self.request("POST", "/api/reset")
        time.sleep(0.1)
        stats2 = self.get("/api/reverse/stats")
        probes = self.get("/api/reverse/probes")
        self.check("R6c reset 清空反向统计与探测记录",
                   sum(stats2["stats"].values()) == 0 and probes["count"] == 0,
                   f"stats_sum={sum(stats2['stats'].values())}, probes={probes['count']}")
        return {"stats_before_reset": stats}

    def write_report(self) -> None:
        self.report_path.parent.mkdir(parents=True, exist_ok=True)
        report = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "base_url": self.base_url,
            "total_checks": len(self.checks),
            "passed": sum(1 for c in self.checks if c["ok"]),
            "failed": sum(1 for c in self.checks if not c["ok"]),
            "checks": self.checks,
            "scenarios": self.scenarios,
            "final_stats": self.get("/api/reverse/stats"),
        }
        self.report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n报告已写入 {self.report_path}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=os.getenv("BASE_URL", "http://127.0.0.1:8000"))
    ap.add_argument("--report", default=os.getenv("REPORT_PATH",
                    str(REPO_ROOT / "data" / "reverse-verify-report.json")))
    args = ap.parse_args()
    runner = ReverseCheckRunner(args.base_url, Path(args.report))
    try:
        return runner.run()
    except Exception as exc:
        print(f"\n核验脚本异常: {type(exc).__name__}: {exc}")
        try:
            runner.write_report()
        except Exception:
            pass
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
