"""反向测距链路(Delay_Req/Delay_Resp)引擎级测试。

真实 asyncio UDP 环回, 所有端口由内核分配(端口 0), 不依赖 Docker。
覆盖:
  R1 单路基本探测: 从钟 -> TC -> 主钟 -> TC -> 从钟, 实收 receiveTimestamp 与驻留修正
  R2 两路同域/同标识/同序号同时探测互不影响
  R3 同路同号在途: 从钟与 TC 双重拒绝
  R4 同路并发不同序号互不影响
  R5 超时后原标识重试, 迟到旧回包先于新回包到达且被从钟判陈旧丢弃
  R6 TC 驻留定点修正链: correction = Delay_Req 入站->发往主钟驻留
  R7 外部独立 UDP socket 模拟从钟直接打 TC 南口
  R8 reset 清空反向链路状态
"""

from __future__ import annotations

import asyncio
import socket
import time
import unittest

from app.config import PathConfig, ReversePathConfig, Settings
from app.engine import TransparentClock
from app.ptp import (
    CORRECTION_SCALE,
    MSG_DELAY_REQ,
    MSG_DELAY_RESP,
    PairKey,
    build_delay_req,
    parse_message,
)


def make_settings() -> Settings:
    return Settings(
        http_host="127.0.0.1",
        http_port=0,
        ingress_bind="127.0.0.1",
        ingress_port=0,
        ingress_target_host="127.0.0.1",
        pair_timeout_s=0.5,
        timeout_action="drop",
        event_log_path="",
        captured_per_path=300,
        pairs_keep=500,
        paths=(
            PathConfig("path-a", "A路", "127.0.0.1", 0, 0),
            PathConfig("path-b", "B路", "127.0.0.1", 0, 0),
        ),
        reverse_bind_host="127.0.0.1",
        reverse_paths=(
            ReversePathConfig("path-a", "A路", "127.0.0.1", 0, 0, 0, 0),
            ReversePathConfig("path-b", "B路", "127.0.0.1", 0, 0, 0, 0),
        ),
        reverse_master_default_delay_ms=10.0,
        reverse_history_keep=100,
    )


class ReverseLinkTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.settings = make_settings()
        self.engine = TransparentClock(self.settings)
        await self.engine.start()
        self.link = self.engine.reverse
        self.clock = "020000fffe000002"

    async def asyncTearDown(self) -> None:
        await self.engine.stop()

    async def _probe(self, path_id: str, seq: int, timeout_s: float = 2.0,
                     master_reply_delay_ms=None, domain: int = 0, port: int = 1):
        return await self.link.probe(
            path_id=path_id, domain=domain, clock_id_hex=self.clock, source_port=port,
            sequence_id=seq, timeout_s=timeout_s, master_reply_delay_ms=master_reply_delay_ms,
        )

    # ------------------------------------------------------------------ R1/R6
    async def test_01_basic_probe_full_loop_and_correction_chain(self) -> None:
        seq = 4101
        rec = await self._probe("path-a", seq, timeout_s=2.0, master_reply_delay_ms=15.0)
        self.assertEqual(rec.status, "ok")
        self.assertEqual(rec.attempt, 1)
        self.assertEqual(rec.master_clock_id, "020000fffe000001")
        self.assertEqual(rec.request_clock_id, self.clock)
        self.assertEqual(rec.request_port, 1)
        # 主钟 receiveTimestamp 是实收时刻: 应落在探测发出之后、回包之前
        self.assertGreaterEqual(rec.receive_timestamp_ns, rec.sent_wall_ns - 5_000_000)
        self.assertLess(rec.receive_timestamp_ns, rec.sent_wall_ns + int(rec.elapsed_ms * 1e6))
        # correction 即 TC 补入的 Delay_Req 驻留(主钟初值 0), 且为正、量级合理(本地回环 < 100ms)
        self.assertIsNotNone(rec.residence_ns)
        self.assertGreater(rec.residence_ns, 0.0)
        self.assertLess(rec.residence_ns, 100_000_000.0)
        # 定点 raw 与 ns 换算一致
        self.assertAlmostEqual(rec.correction_raw / CORRECTION_SCALE, rec.correction_ns, places=6)
        # TC 侧同键留档的驻留与从钟解出的一致
        hist = self.link._history_find("path-a", f"d0/{self.clock}/p1/seq{seq}")
        self.assertIsNotNone(hist)
        self.assertAlmostEqual(float(hist.residence_ns), rec.residence_ns, places=3)
        self.assertTrue(hist.forwarded_resp)
        # 统计
        self.assertEqual(self.link.stats["slave_ok"], 1)
        self.assertEqual(self.link.stats["tc_delay_req_forwarded"], 1)
        self.assertEqual(self.link.stats["tc_delay_resp_forwarded"], 1)
        self.assertEqual(self.link.stats["master_delay_resp_sent"], 1)

    # ---------------------------------------------------------------------- R2
    async def test_02_two_paths_same_identity_and_seq_concurrent(self) -> None:
        seq = 4202
        key = lambda pid: None  # noqa: E731
        results = await asyncio.gather(
            self._probe("path-a", seq, timeout_s=2.0, master_reply_delay_ms=12.0),
            self._probe("path-b", seq, timeout_s=2.0, master_reply_delay_ms=12.0),
        )
        for rec in results:
            self.assertEqual(rec.status, "ok")
            self.assertEqual(rec.sequence_id, seq)
            self.assertEqual(rec.domain, 0)
            self.assertEqual(rec.clock_id, self.clock)
        # 两路各有独立的 TC 在途/历史, 互不冲突
        self.assertEqual(self.link.stats["tc_delay_req_rejected"], 0)
        self.assertEqual(self.link.stats["slave_conflict"], 0)
        for pid in ("path-a", "path-b"):
            hist = self.link._history_find(pid, f"d0/{self.clock}/p1/seq{seq}")
            self.assertIsNotNone(hist)
            self.assertEqual(hist.attempt, 1)

    # ---------------------------------------------------------------------- R3
    async def test_03_same_path_same_seq_in_flight_rejected(self) -> None:
        seq = 4303
        # 主钟延迟 400ms, 制造足够长的在途窗口
        first = asyncio.create_task(
            self._probe("path-a", seq, timeout_s=2.0, master_reply_delay_ms=400.0)
        )
        await asyncio.sleep(0.08)  # 等第一个请求穿过从钟/TC 进入在途
        dup = await self._probe("path-a", seq, timeout_s=1.0)
        self.assertEqual(dup.status, "conflict")
        self.assertEqual(self.link.stats["slave_conflict"], 1)
        # 原始探测仍能正常结束
        ok = await first
        self.assertEqual(ok.status, "ok")
        # TC 侧在途窗口内若再来一份同键 Delay_Req 也会被拒绝(用原始 socket 直打验证网络级拒绝)
        sk = self.link.sockets["path-a"]
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.bind(("127.0.0.1", 0))  # 显式空闲端口, 避免与内部端点临时端口碰撞
            # 先起一个新在途(同键新一轮)
            t2 = asyncio.create_task(
                self._probe("path-a", seq, timeout_s=2.0, master_reply_delay_ms=300.0)
            )
            await asyncio.sleep(0.08)
            raw = build_delay_req(domain=0, sequence_id=seq,
                                  clock_id=bytes.fromhex(self.clock), source_port=1)
            sock.sendto(raw, ("127.0.0.1", sk.tc_south_actual))
            await asyncio.sleep(0.1)
            self.assertGreaterEqual(self.link.stats["tc_delay_req_rejected"], 1)
            rec2 = await t2
            self.assertEqual(rec2.status, "ok")
            self.assertEqual(rec2.attempt, 2)
        finally:
            sock.close()

    # ---------------------------------------------------------------------- R4
    async def test_04_same_path_concurrent_different_seq(self) -> None:
        async def one(seq: int, delay_ms: float):
            return await self._probe("path-b", seq, timeout_s=2.0, master_reply_delay_ms=delay_ms)

        results = await asyncio.gather(one(4401, 10.0), one(4402, 25.0), one(4403, 40.0))
        self.assertEqual([r.status for r in results], ["ok", "ok", "ok"])
        self.assertEqual(sorted(r.sequence_id for r in results), [4401, 4402, 4403])
        self.assertEqual(self.link.stats["slave_conflict"], 0)
        self.assertEqual(self.link.stats["tc_delay_req_rejected"], 0)

    # ---------------------------------------------------------------------- R5
    async def test_05_timeout_retry_stale_resp_arrives_before_new_resp(self) -> None:
        seq = 4505
        key_str = f"d0/{self.clock}/p1/seq{seq}"
        # 第一轮: 主钟 600ms 才回, 从钟超时 250ms
        first = await self._probe("path-a", seq, timeout_s=0.25, master_reply_delay_ms=600.0)
        self.assertEqual(first.status, "timeout")
        self.assertEqual(first.attempt, 1)
        self.assertTrue(self.link.stats["slave_timeout"] >= 1)
        # TC 侧条目仍在(等待迟到旧回包)
        self.assertIn(key_str, self.link.tc_pending["path-a"])

        # 立即用原标识/原序号重试: 主钟本次延迟 20ms, 超时放宽到 2s
        t_retry = asyncio.create_task(
            self._probe("path-a", seq, timeout_s=2.0, master_reply_delay_ms=20.0)
        )
        # 让第二轮请求先发出(此时第一轮的旧回包 600ms 点尚未到)
        await asyncio.sleep(0.05)
        # 第二轮无论仍在途还是已快速收包, attempt 都应为 2; 在途时查 pending, 否则查历史
        pending_entry = self.link.tc_pending["path-a"].get(key_str)
        if pending_entry is not None:
            self.assertEqual(pending_entry.attempt, 2)
        else:
            hist = self.link._history_find("path-a", key_str)
            self.assertIsNotNone(hist)
            self.assertEqual(hist.attempt, 2)

        second = await t_retry
        self.assertEqual(second.status, "ok")
        self.assertEqual(second.attempt, 2)

        # 等待第一轮迟到旧回包完成它的旅程(600ms 点之后)
        await asyncio.sleep(0.45)
        # 从钟至少丢弃过一个迟到旧回包
        self.assertGreaterEqual(self.link.stats["slave_stale_ignored"], 1)
        # TC 把旧回包也转发给了发起从钟(转发本身不违规, 丢弃判定在从钟)
        self.assertGreaterEqual(self.link.stats["tc_stale_resp_forwarded"], 1)
        # 第二轮结果不被旧回包污染: receiveTimestamp 晚于第二轮请求发出时刻
        self.assertGreaterEqual(second.receive_timestamp_ns, second.sent_wall_ns - 5_000_000)
        # 事件流可追溯
        kinds = [e.kind for e in self.engine.store.events]
        self.assertIn("slave-timeout", kinds)
        self.assertIn("slave-stale-drop", kinds)
        self.assertIn("tc-south-stale-resp", kinds)

    # ---------------------------------------------------------------------- R7
    async def test_06_external_udp_slave_socket(self) -> None:
        """测试侧独立 socket 扮演从钟, 直接向 TC 南口发 Delay_Req 并收 Delay_Resp。

        阻塞式 recvfrom 放在工作线程里, 避免卡住 asyncio 事件循环(真实进程内
        从钟与本引擎本来就不在同一线程)。
        """
        import threading

        seq = 4606
        sk = self.link.sockets["path-b"]
        box: dict = {}

        def ext_client() -> None:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            try:
                sock.bind(("127.0.0.1", 0))  # 显式空闲端口, 避免与内部端点临时端口碰撞
                bound_port = sock.getsockname()[1]
                box["bound_port"] = bound_port
                sock.settimeout(2.0)
                frame = build_delay_req(domain=0, sequence_id=seq,
                                        clock_id=bytes.fromhex(self.clock), source_port=1)
                sock.sendto(frame, ("127.0.0.1", sk.tc_south_actual))
                data, _addr = sock.recvfrom(2048)
                box["data"] = data
            except Exception as exc:  # noqa: BLE001
                box["err"] = repr(exc)
            finally:
                sock.close()

        t = threading.Thread(target=ext_client)
        t.start()
        await asyncio.sleep(0.8)
        t.join()
        self.assertNotIn("err", box, box.get("err"))
        bound_port = box["bound_port"]
        internal_ports = {sk.slave_port, sk.tc_south_actual, sk.tc_north_actual, sk.master_actual}
        self.assertNotIn(bound_port, internal_ports)
        msg = parse_message(box["data"])
        self.assertEqual(msg.message_type, MSG_DELAY_RESP)
        self.assertEqual(msg.sequence_id, seq)
        self.assertEqual(msg.request_clock_id, self.clock)
        self.assertEqual(msg.clock_id, "020000fffe000001")  # 主钟身份
        self.assertGreater(msg.correction_ns, 0.0)  # TC 驻留已补入
        # 回包确实沿请求通道回到外部 socket 的地址(TC 记录的 requester 是外部口, 非内置从钟口)
        hist = self.link._history_find("path-b", f"d0/{self.clock}/p1/seq{seq}")
        self.assertIsNotNone(hist)
        self.assertEqual(hist.requester_addr[1], bound_port)
        self.assertNotEqual(hist.requester_addr[1], sk.slave_port)

    # ---------------------------------------------------------------------- R8
    async def test_07_reset_clears_reverse_state(self) -> None:
        seq = 4707
        rec = await self._probe("path-a", seq, timeout_s=2.0, master_reply_delay_ms=10.0)
        self.assertEqual(rec.status, "ok")
        self.assertGreater(len(self.link.records), 0)
        self.engine.reset_runtime()
        self.assertEqual(len(self.link.records), 0)
        self.assertEqual(len(self.link.master_plans), 0)
        for pid in ("path-a", "path-b"):
            self.assertEqual(self.link.tc_pending[pid], {})
            self.assertEqual(len(self.link.tc_history[pid]), 0)
            self.assertEqual(self.link.slave_pending[pid], {})
        self.assertEqual(sum(self.link.stats.values()), 0)
        # reset 后同序号可重新作为第 1 轮探测
        again = await self._probe("path-a", seq, timeout_s=2.0, master_reply_delay_ms=10.0)
        self.assertEqual(again.status, "ok")
        self.assertEqual(again.attempt, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
