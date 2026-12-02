"""MPTCP 演练页端到端测试：通过 FastAPI TestClient 驱动全部 API。

重点场景：两级确认（TCP ACK / DATA_ACK）交错下的断线补发与缓存回收。
仅依赖 fastapi + httpx，运行方式：
    .venv/bin/python -m pytest tests/ -q   （若装了 pytest）
    .venv/bin/python tests/test_drill.py   （无 pytest 时直接运行）
"""
from __future__ import annotations

import sys
import unittest

sys.path.insert(0, ".")
from fastapi.testclient import TestClient  # noqa: E402

from app.main import app  # noqa: E402

MSS = 2048
WIN = 8 * 1024
BUF = 32 * 1024
INIT_DSN = 4000


class DrillTest(unittest.TestCase):
    def setUp(self):
        self.c = TestClient(app)
        r = self.c.post("/api/reset")
        self.assertEqual(r.status_code, 200, r.text)

    def s(self):
        return self.c.get("/api/state").json()

    def write(self, size):
        r = self.c.post("/api/write", json={"size": size})
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def tcp_ack(self, name, ack, expect_ok=True):
        r = self.c.post(f"/api/subflow/{name}/tcp-ack", json={"ack_no": ack})
        if expect_ok:
            self.assertEqual(r.status_code, 200, r.text)
        return r

    def data_ack(self, dsn, expect_ok=True):
        r = self.c.post("/api/data-ack", json={"ack_dsn": dsn})
        if expect_ok:
            self.assertEqual(r.status_code, 200, r.text)
        return r

    def disconnect(self, name):
        r = self.c.post(f"/api/subflow/{name}/disconnect")
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    def reconnect(self, name):
        r = self.c.post(f"/api/subflow/{name}/reconnect", json={})
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    # ------------------------------------------------------------------
    def test_01_page_and_state(self):
        r = self.c.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn("MPTCP", r.text)
        st = self.s()
        self.assertEqual(st["buffer"]["limit"], BUF)
        self.assertEqual(st["buffer"]["free"], BUF)
        self.assertEqual(st["connection"]["data_ack"], INIT_DSN)
        self.assertTrue(st["subflows"]["A"]["online"])
        self.assertTrue(st["subflows"]["B"]["online"])

    def test_02_two_level_ack_interleaved_disconnect_retrans(self):
        # ---- 1) 写入 16 KiB（8 段），两路轮转自动发送 ----
        for _ in range(8):
            self.write(MSS)
        st = self.s()
        A, B = st["subflows"]["A"], st["subflows"]["B"]
        # 两路轮转各发 4 段（共 8 段），8 KiB 窗口全部占满，无待发
        self.assertEqual(st["pending_ranges"], [])
        self.assertEqual(A["bytes_sent"], 8 * 1024)
        self.assertEqual(B["bytes_sent"], 8 * 1024)
        self.assertEqual(A["window_available"], 0)   # 窗口被在途占满
        self.assertEqual(B["window_available"], 0)
        self.assertEqual(st["buffer"]["used"], 16 * 1024)
        # A 的 DSN 区间（轮转：A 拿第 1、3、5、7 段）
        self.assertEqual(
            A["unacked_dsn_ranges"],
            [[4000, 6048], [8096, 10144], [12192, 14240], [16288, 18336]],
        )
        # 各子流 TCP 序号空间独立（ISS=1000 / 2000，各发 8 KiB）
        self.assertEqual(A["send_nxt"], 1000 + 8 * 1024)
        self.assertEqual(B["send_nxt"], 2000 + 8 * 1024)

        # ---- 2) DATA_ACK 只确认到 DSN 10240（覆盖 A 前两段 + B 第一段）----
        self.data_ack(10240)
        st = self.s()
        # 关键断言 1：只有 DATA_ACK、两路都未 TCP 确认 -> 一个字节都不能回收
        self.assertEqual(st["connection"]["reclaim_base"], INIT_DSN)
        self.assertEqual(st["buffer"]["used"], 16 * 1024)

        # ---- 3) A 路 TCP ACK 到 5096（确认 A 前两段 4096 B）----
        self.tcp_ack("A", 5096)
        st = self.s()
        A = st["subflows"]["A"]
        self.assertEqual(A["bytes_acked"], 4096)
        self.assertEqual(A["window_available"], 4096)  # 只释放 A 自己窗口
        self.assertEqual(st["subflows"]["B"]["window_available"], 0)
        # 关键断言 2：DATA_ACK 到 10240 覆盖 A 的两个完整段 [4000,6048)、
        # [8096,10144) 共 4 KiB；A 自己 TCP 确认后两级齐备，回收这 4 KiB。
        # 注意 B 的在途段 [6048,8096) 夹在中间仍占用缓存，因此连续回收点
        # reclaim_base 只推进到 6048（非连续回收不强行推进 base）
        self.assertEqual(st["connection"]["reclaim_base"], 6048)
        self.assertEqual(st["connection"]["bytes_reclaimed"], 2 * MSS)
        self.assertEqual(st["buffer"]["used"], 12 * 1024)

        # ---- 4) 断开 A：在途且未获 DATA_ACK 的区间移交 B 补发 ----
        st = self.disconnect("A")
        self.assertFalse(st["subflows"]["A"]["online"])
        # A 剩余在途 [12192,14240)、[16288,18336) 均未获 DATA_ACK，全部移交
        self.assertEqual(
            st["retrans_queue"], [[12192, 14240], [16288, 18336]]
        )
        # B 窗口满（8 KiB 在途），补发排队、暂发不出去
        self.assertEqual(st["subflows"]["B"]["retrans_sent"], 0)
        self.assertEqual(st["subflows"]["B"]["window_available"], 0)

        # ---- 5) B 路 TCP ACK 前两段（到 6096），腾出 4 KiB 窗口 ----
        st = self.tcp_ack("B", 6096).json()
        B = st["subflows"]["B"]
        # 关键断言 3：B 用自己的 TCP 序号/窗口补发原 A 的两段（窗口够 4KiB）
        self.assertEqual(B["retrans_sent"], 2 * MSS)
        retrans = [s for s in B["segments"] if s["kind"] == "retrans"]
        self.assertEqual(len(retrans), 2)
        self.assertEqual(retrans[0]["dsn_range"], [12192, 14240])  # DSN 沿用
        self.assertEqual(retrans[1]["dsn_range"], [16288, 18336])
        self.assertTrue(all(s["origin"] == "A" for s in retrans))
        # TCP 序号走 B 自己的空间：B 原 send_nxt=10192
        self.assertEqual(retrans[0]["tcp_range"], [10192, 12240])
        self.assertEqual(retrans[1]["tcp_range"], [12240, 14288])
        # 补发后 B 窗口重新占满，补发队列清空
        self.assertEqual(B["window_available"], 0)
        self.assertEqual(st["retrans_queue"], [])
        # 补发复用原字节：A 断线释放了 4 KiB 引用、B 补发重新持有，
        # 缓存净占用 = 原 12 KiB - A 释放 4 KiB + B 重新计数 4 KiB = 12 KiB
        # （实际因 A 另两段已回收，此处为 10144 B，见下）
        self.assertEqual(st["buffer"]["used"], 10144)

        # ---- 6) DATA_ACK 推进到 14240，覆盖第一个补发段 ----
        st = self.data_ack(14240).json()
        # 关键断言 4：补发段虽有 DATA_ACK，但 B 尚未 TCP 确认 -> 不得回收
        self.assertEqual(st["connection"]["reclaim_base"], 12192)
        self.assertEqual(st["retrans_queue"], [])

        # ---- 7) B 再 ACK 一段（到 8144），只释放窗口，不改 DATA_ACK ----
        st = self.tcp_ack("B", 8144).json()
        self.assertEqual(st["connection"]["reclaim_base"], 12192)
        self.assertEqual(st["subflows"]["B"]["window_available"], MSS)

        # ---- 8) B 一次性 ACK 到 send_nxt（确认全部，含两个补发段）----
        st = self.tcp_ack("B", st["subflows"]["B"]["send_nxt"]).json()
        # 关键断言 5：DATA_ACK 只到 14240，14240 之后仍不能回收
        self.assertEqual(st["connection"]["reclaim_base"], 14240)
        self.assertEqual(st["subflows"]["B"]["unacked_dsn_ranges"], [])
        self.assertEqual(st["subflows"]["B"]["window_available"], WIN)

        # ---- 9) DATA_ACK 补齐到 write_nxt：两级齐备，全部回收 ----
        st = self.data_ack(st["connection"]["write_nxt"]).json()
        self.assertEqual(st["connection"]["reclaim_base"], 20384)
        self.assertEqual(st["buffer"]["used"], 0)
        self.assertEqual(st["buffer"]["free"], BUF)
        self.assertEqual(st["connection"]["bytes_data_acked"], 16 * 1024)
        # 断线路 A 的累计 ACK 停在断前值，未被 B 的 ACK 影响
        self.assertEqual(st["subflows"]["A"]["bytes_acked"], 4096)
        # B：原始 8 KiB + 代 A 补发 4 KiB
        self.assertEqual(st["subflows"]["B"]["bytes_acked"],
                         8 * 1024 + 4096)

    def test_03_data_ack_alone_never_reclaims(self):
        self.write(4096)
        st = self.data_ack(INIT_DSN + 4096).json()
        # 只有 DATA_ACK，没有任何子流 TCP ACK
        self.assertEqual(st["connection"]["reclaim_base"], INIT_DSN)
        self.assertEqual(st["buffer"]["used"], 4096)
        # 两路各自 TCP 确认后才回收
        st = self.tcp_ack("A", 1000 + MSS).json()
        st = self.tcp_ack("B", 2000 + MSS).json()
        self.assertEqual(st["connection"]["reclaim_base"], INIT_DSN + 4096)
        self.assertEqual(st["buffer"]["used"], 0)

    def test_04_buffer_backpressure_and_reuse(self):
        # 写满 32 KiB：两路窗口共 16 KiB 在途，其余 16 KiB 排队待发，
        # 但所有字节都占着正文缓存
        for _ in range(16):
            self.write(MSS)
        st = self.s()
        self.assertEqual(st["buffer"]["used"], BUF)
        self.assertEqual(st["buffer"]["free"], 0)
        self.assertEqual(
            sum(e - s for s, e in st["pending_ranges"]), 16 * 1024
        )
        r = self.c.post("/api/write", json={"size": 1})
        self.assertEqual(r.status_code, 400)  # 余量不足被拒
        # 全部两级确认后回收。ACK 会释放窗口、触发 pump 把待发字节继续
        # 发出，因此需循环 ACK 各路最新 send_nxt，直到再无在途段
        self.data_ack(INIT_DSN + BUF)
        for _ in range(20):
            cur = self.s()
            a, b = cur["subflows"]["A"], cur["subflows"]["B"]
            if not a["unacked_dsn_ranges"] and not b["unacked_dsn_ranges"]:
                break
            if a["unacked_dsn_ranges"]:
                cur = self.tcp_ack("A", a["send_nxt"]).json()
            if cur["subflows"]["B"]["unacked_dsn_ranges"]:
                cur = self.tcp_ack(
                    "B", cur["subflows"]["B"]["send_nxt"]).json()
        st = cur
        self.assertEqual(st["buffer"]["free"], BUF)
        self.assertEqual(st["buffer"]["used"], 0)
        st = self.write(MSS)
        self.assertEqual(st["buffer"]["used"], MSS)

    def test_05_validation_and_reconnect(self):
        self.write(MSS)
        # 越界 ACK
        r = self.tcp_ack("A", 999999, expect_ok=False)
        self.assertEqual(r.status_code, 400)
        r = self.data_ack(INIT_DSN - 1, expect_ok=False)
        self.assertEqual(r.status_code, 400)
        # 未知子流
        r = self.c.post("/api/subflow/C/disconnect")
        self.assertEqual(r.status_code, 404)
        # 断开后不能再收 ACK；重连后新代次、新序号空间
        st_before = self.disconnect("A")
        old_nxt = st_before["subflows"]["A"]["send_nxt"]
        r = self.tcp_ack("A", 1000, expect_ok=False)
        self.assertEqual(r.status_code, 400)
        st = self.reconnect("A")
        A = st["subflows"]["A"]
        self.assertTrue(A["online"])
        self.assertEqual(A["incarnation"], 2)
        self.assertGreater(A["iss"], old_nxt)   # 新 ISS 高于断流时序号
        self.assertEqual(A["segments"], [])
        self.assertEqual(A["unacked_dsn_ranges"], [])

    def test_06_disconnect_with_all_data_acked(self):
        # 全部数据已获两级确认后断流，不应产生补发队列
        self.write(MSS)
        self.write(MSS)  # 两段：A、B 各一段
        st = self.s()
        self.data_ack(INIT_DSN + 2 * MSS)
        # ACK 到各路自己的 send_nxt（序号空间独立）
        self.tcp_ack("A", st["subflows"]["A"]["send_nxt"])
        self.tcp_ack("B", st["subflows"]["B"]["send_nxt"])
        st = self.disconnect("A")
        self.assertEqual(st["retrans_queue"], [])
        self.assertEqual(st["buffer"]["used"], 0)

    def test_07_retrans_requires_new_flow_tcp_ack(self):
        # 补发字节同样受两级确认约束：原属路断开后只有补发路 B 在线，
        # DATA_ACK 覆盖补发段但 B 未 TCP 确认前不得回收
        for _ in range(8):
            self.write(MSS)
        # 断 A：A 的 4 段在途全部移交（此时无任何 DATA_ACK）
        st = self.disconnect("A")
        handed = [[4000, 6048], [8096, 10144], [12192, 14240], [16288, 18336]]
        self.assertEqual(st["retrans_queue"], handed)
        # B 窗口满，补发排队；ACK 一段腾出一个 MSS，只补发一段
        st = self.tcp_ack("B", 2000 + MSS).json()
        retrans = [s for s in st["subflows"]["B"]["segments"]
                   if s["kind"] == "retrans"]
        self.assertEqual(len(retrans), 1)
        first_rt = retrans[0]["dsn_range"]
        # DATA_ACK 直接覆盖到补发段末尾
        st = self.data_ack(first_rt[1]).json()
        # B 尚未 TCP 确认该补发段 -> 该 DSN 仍在 B 在途集合，缓存不能释放
        def covers(ranges, point):
            return any(s <= point < e for s, e in ranges)
        self.assertTrue(
            covers(st["subflows"]["B"]["unacked_dsn_ranges"], first_rt[0]))
        # 循环 ACK 排空 B 在途（每次 ACK 可能触发 pump 继续补发）
        for _ in range(20):
            cur = self.s()["subflows"]["B"]
            if not cur["unacked_dsn_ranges"]:
                break
            st = self.tcp_ack("B", cur["send_nxt"]).json()
        self.assertEqual(st["subflows"]["B"]["unacked_dsn_ranges"], [])
        # 此时 DATA_ACK 只到 first_rt[1]，补发路虽 TCP 确认但后续字节
        # 尚无 DATA_ACK -> 缓存不应清空
        self.assertGreater(st["buffer"]["used"], 0)
        # DATA_ACK 补齐到 write_nxt 后两级齐备，缓存才全部回收
        st = self.data_ack(st["connection"]["write_nxt"]).json()
        self.assertEqual(st["buffer"]["used"], 0)
        self.assertEqual(st["buffer"]["free"], BUF)


if __name__ == "__main__":
    unittest.main(verbosity=2)
