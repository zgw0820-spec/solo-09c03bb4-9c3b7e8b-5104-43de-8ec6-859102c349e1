"""应用层分片复用演练端到端测试（FastAPI TestClient）。

覆盖：多件大小悬殊制品轮流取得 DSN 区间、每片 ≤ 1 MSS、同件内偏移
递增、区间归属固定；32 KiB 正文缓存两级确认回收与自动续发；TCP ACK
按段末提交；DATA_ACK 可落在段内、越过连续已发前沿拒绝且状态不变；
每件制品分别统计已发 / 已获 DATA_ACK 字节；单件待发时也利用两路窗口。

运行：
    .venv/bin/python -m pytest tests/ -q
    .venv/bin/python tests/test_multipart.py
"""
from __future__ import annotations

import copy
import sys
import unittest

sys.path.insert(0, ".")
from fastapi.testclient import TestClient  # noqa: E402

from app.main import app  # noqa: E402

MSS = 2048
WIN = 8 * 1024
BUF = 32 * 1024
INIT_DSN = 4000


class MultipartTest(unittest.TestCase):
    def setUp(self):
        self.c = TestClient(app)
        r = self.c.post("/api/mp/reset")
        self.assertEqual(r.status_code, 200, r.text)

    def s(self):
        return self.c.get("/api/mp/state").json()

    def register(self, name, size, expect_ok=True):
        r = self.c.post("/api/mp/artifacts", json={"name": name, "size": size})
        if expect_ok:
            self.assertEqual(r.status_code, 200, r.text)
            return r.json()
        return r

    def tcp_ack(self, name, ack, expect_ok=True):
        r = self.c.post(f"/api/mp/subflow/{name}/tcp-ack", json={"ack_no": ack})
        if expect_ok:
            self.assertEqual(r.status_code, 200, r.text)
        return r

    def data_ack(self, dsn, expect_ok=True):
        r = self.c.post("/api/mp/data-ack", json={"ack_dsn": dsn})
        if expect_ok:
            self.assertEqual(r.status_code, 200, r.text)
        return r

    def ack_flow_all(self, name):
        f = self.s()["subflows"][name]
        if f["unacked_dsn_ranges"]:
            return self.tcp_ack(name, f["send_nxt"]).json()
        return self.s()

    def drain(self, rounds=80):
        """交替推进两路 TCP ACK 与 DATA_ACK，直到缓存清空且无待发。"""
        st = self.s()
        for _ in range(rounds):
            st = self.s()
            if (st["buffer"]["used"] == 0 and not st["pending"]
                    and st["connection"]["sent_nxt"] ==
                    st["connection"]["alloc_nxt"]):
                break
            changed = False
            for name in ("A", "B"):
                f = st["subflows"][name]
                if f["unacked_dsn_ranges"]:
                    st = self.tcp_ack(name, f["send_nxt"]).json()
                    changed = True
            if st["connection"]["sent_nxt"] > st["connection"]["data_ack"]:
                st = self.data_ack(st["connection"]["sent_nxt"]).json()
                changed = True
            if not changed:
                break
        return st

    # ------------------------------------------------------------------
    def test_01_page_and_empty_connection(self):
        r = self.c.get("/mp")
        self.assertEqual(r.status_code, 200)
        self.assertIn("分片复用", r.text)
        st = self.s()
        self.assertEqual(st["mode"], "multipart")
        self.assertEqual(st["buffer"]["limit"], BUF)
        self.assertEqual(st["buffer"]["free"], BUF)
        self.assertEqual(st["connection"]["data_ack"], INIT_DSN)
        self.assertEqual(st["connection"]["alloc_nxt"], INIT_DSN)
        self.assertEqual(st["connection"]["sent_nxt"], INIT_DSN)
        self.assertEqual(st["artifacts"], [])
        for name in ("A", "B"):
            self.assertTrue(st["subflows"][name]["online"])
            self.assertEqual(st["subflows"][name]["window_available"], WIN)

    def test_02_large_artifact_alloc_ge_mss_and_two_flows(self):
        # 单件 40 KiB（超过缓存上限），登记后按缓存余量自动分配并发送
        st = self.register("大包", 40 * 1024)
        art = st["artifacts"][0]
        self.assertEqual(art["size"], 40 * 1024)
        # 正文缓存只有 32 KiB -> 最多分配 32 KiB，其余 8 KiB 待分配
        self.assertEqual(art["bytes_allocated"], BUF)
        self.assertEqual(art["remaining_unallocated"], 8 * 1024)
        self.assertEqual(st["buffer"]["used"], BUF)
        # 每片不超过 1 MSS，偏移严格递增且连续，DSN 严格递增且连续
        allocs = art["allocations"]
        self.assertTrue(all(a["offset_range"][1] - a["offset_range"][0] <= MSS
                            for a in allocs))
        self.assertTrue(all(a["dsn_range"][1] - a["dsn_range"][0] <= MSS
                            for a in allocs))
        pos = 0
        for a in allocs:
            self.assertEqual(a["offset_range"][0], pos)
            pos = a["offset_range"][1]
        self.assertEqual(pos, BUF)
        dsn = INIT_DSN
        for a in allocs:
            self.assertEqual(a["dsn_range"][0], dsn)
            dsn = a["dsn_range"][1]
        self.assertEqual(dsn, st["connection"]["alloc_nxt"])
        # 只有一件待发时也利用两路窗口：A、B 都发了 8 KiB
        A, B = st["subflows"]["A"], st["subflows"]["B"]
        self.assertEqual(A["bytes_sent"], WIN)
        self.assertEqual(B["bytes_sent"], WIN)
        self.assertEqual(st["connection"]["sent_nxt"], INIT_DSN + 2 * WIN)
        self.assertEqual(art["bytes_sent"], 2 * WIN)
        self.assertEqual(len(st["pending"]), 8)   # 剩余 16 KiB 待发

    def test_03_interleaved_artifacts_round_robin(self):
        # 小件 1 KiB 与大件 40 KiB 共用连接：分配在小件完成后转向大件
        st = self.register("小件", 1024)
        st = self.register("大件", 40 * 1024)
        arts = {a["name"]: a for a in st["artifacts"]}
        # 小件只有一片 1 KiB，占用首个 DSN 区间
        self.assertEqual(len(arts["小件"]["allocations"]), 1)
        self.assertEqual(arts["小件"]["allocations"][0]["dsn_range"],
                         [INIT_DSN, INIT_DSN + 1024])
        # 之后轮到的大件各片之间没有小件插队（小件已分配完）
        self.assertEqual(arts["大件"]["allocations"][0]["dsn_range"],
                         [INIT_DSN + 1024, INIT_DSN + 1024 + MSS])
        # 小件已全部发出，大件正在发送；两件各自统计进度
        self.assertEqual(arts["小件"]["bytes_sent"], 1024)
        self.assertEqual(arts["大件"]["bytes_sent"], 2 * WIN - 1024)
        self.assertEqual(st["connection"]["sent_nxt"], INIT_DSN + 2 * WIN)

    def test_04_midflight_small_artifact_joins(self):
        # 大件先登记并已发出首批分片；缓存已满时登记小件先排队
        st = self.register("大件", 40 * 1024)
        big_allocs_before = copy.deepcopy(st["artifacts"][0]["allocations"])
        self.assertEqual(st["buffer"]["free"], 0)
        st = self.register("小件", 2048)
        arts = {a["name"]: a for a in st["artifacts"]}
        small = arts["小件"]
        # 缓存无余量：小件暂不分配，但登记已生效
        self.assertEqual(small["allocations"], [])
        self.assertEqual(small["status"], "待分配")
        # 推进多轮交错确认 -> 缓存释放后小件立即取得新 DSN 区间，
        # 且不改变大件已分配区间的归属
        st = self.s()
        small_done_while_big_unfinished = False
        for _ in range(30):
            st = self.s()
            for name in ("A", "B"):
                f = st["subflows"][name]
                if f["unacked_dsn_ranges"]:
                    st = self.tcp_ack(name, f["send_nxt"]).json()
            # DATA_ACK 按 4 KiB 交错推进，便于观察两件制品的不同进度
            if st["connection"]["sent_nxt"] > st["connection"]["data_ack"]:
                target = min(st["connection"]["sent_nxt"],
                             st["connection"]["data_ack"] + 4096)
                st = self.data_ack(target).json()
            arts = {a["name"]: a for a in st["artifacts"]}
            if (arts["小件"]["bytes_data_acked"] == 2048
                    and arts["大件"]["bytes_data_acked"] < 40 * 1024):
                small_done_while_big_unfinished = True
            if st["buffer"]["used"] == 0 and not st["pending"]:
                break
        arts = {a["name"]: a for a in st["artifacts"]}
        small = arts["小件"]
        self.assertEqual(arts["大件"]["allocations"][:len(big_allocs_before)],
                         big_allocs_before)
        self.assertTrue(small["allocations"])
        for al in small["allocations"]:
            self.assertLessEqual(al["dsn_range"][1] - al["dsn_range"][0], MSS)
        self.assertEqual(small["bytes_sent"], 2048)
        # 小件的 2 KiB 先于大件完成：各自独立统计进度
        self.assertTrue(small_done_while_big_unfinished)
        self.assertEqual(small["bytes_data_acked"], 2048)
        self.assertEqual(small["status"], "已完成")
        self.assertEqual(arts["大件"]["bytes_data_acked"], 40 * 1024)

    def test_05_tcp_ack_must_end_on_segment_boundary(self):
        self.register("件", 4 * 1024)
        st = self.s()
        a = st["subflows"]["A"]
        first_end = a["segments"][0]["tcp_range"][1]
        # 段内 ACK 一律拒绝
        r = self.tcp_ack("A", first_end - 1, expect_ok=False)
        self.assertEqual(r.status_code, 400)
        self.assertIn("段末", r.json()["detail"])
        # 拒绝后状态不变
        self.assertEqual(self.s()["subflows"]["A"]["snd_una"], a["snd_una"])
        # 段末 ACK 接受
        st = self.tcp_ack("A", first_end).json()
        self.assertEqual(st["subflows"]["A"]["snd_una"], first_end)
        self.assertGreater(st["subflows"]["A"]["window_available"], 0)

    def test_06_data_ack_inside_segment_and_reject_beyond_sent(self):
        # 1 KiB 小件只占 A 一片；再登记大件，使分配前沿超过已发前沿
        self.register("件", 40 * 1024)
        st = self.s()
        sent_nxt = st["connection"]["sent_nxt"]
        alloc_nxt = st["connection"]["alloc_nxt"]
        self.assertGreater(alloc_nxt, sent_nxt)
        # 落在段内（非段末）的 DATA_ACK 允许
        st = self.data_ack(INIT_DSN + 100).json()
        self.assertEqual(st["connection"]["data_ack"], INIT_DSN + 100)
        # 重复确认不增加进度
        events = st["connection"]["data_ack_events"]
        st = self.data_ack(INIT_DSN + 100).json()
        self.assertEqual(st["connection"]["data_ack_events"], events)
        self.assertEqual(st["connection"]["bytes_data_acked"], 100)
        # 越过连续已发前沿（但未越过分配前沿）必须拒绝且状态不变
        snapshot = copy.deepcopy(st)
        r = self.data_ack(sent_nxt + 1, expect_ok=False)
        self.assertEqual(r.status_code, 400)
        self.assertEqual(self.s(), snapshot)
        # 回退确认也拒绝
        self.data_ack(INIT_DSN - 1, expect_ok=False)
        self.assertEqual(self.s(), snapshot)
        # 分配了但未发出的字节（alloc_nxt 与 sent_nxt 之间）不能确认
        self.data_ack(alloc_nxt, expect_ok=False)

    def test_07_two_level_reclaim_and_auto_continue(self):
        self.register("大件", 40 * 1024)
        st = self.s()
        # DATA_ACK 覆盖前 8 KiB，两路都未 TCP ACK -> 不回收
        st = self.data_ack(INIT_DSN + 8192).json()
        self.assertEqual(st["connection"]["bytes_reclaimed"], 0)
        self.assertEqual(st["buffer"]["used"], BUF)
        # A 路 TCP ACK 到 send_nxt：A 发过的字节两级齐备才回收；
        # B 仍有一半在途，回收点只能推进到 B 的第一段之前
        st = self.ack_flow_all("A")
        self.assertGreater(st["connection"]["bytes_reclaimed"], 0)
        reclaimed_after_a = st["connection"]["bytes_reclaimed"]
        # 回收腾出缓存余量 -> 自动续分配、续发，无需再调任何接口
        self.assertEqual(st["buffer"]["used"], BUF)  # 立即被新分配填满
        self.assertEqual(st["connection"]["alloc_nxt"],
                         INIT_DSN + BUF + reclaimed_after_a)
        self.assertGreater(st["connection"]["sent_nxt"], INIT_DSN + 8192)
        # B 路也确认后继续推进
        st = self.ack_flow_all("B")
        self.assertGreaterEqual(st["connection"]["bytes_reclaimed"],
                                reclaimed_after_a)

    def test_08_full_drain_and_per_artifact_progress(self):
        self.register("小件", 3000)
        self.register("大件", 40 * 1024)
        st = self.drain()
        arts = {a["name"]: a for a in st["artifacts"]}
        # 全部字节发送并被 DATA_ACK 确认
        for a in arts.values():
            self.assertEqual(a["bytes_sent"], a["size"])
            self.assertEqual(a["bytes_data_acked"], a["size"])
            self.assertEqual(a["status"], "已完成")
        self.assertEqual(st["connection"]["sent_nxt"],
                         INIT_DSN + 3000 + 40 * 1024)
        self.assertEqual(st["connection"]["data_ack"],
                         st["connection"]["sent_nxt"])
        self.assertEqual(st["buffer"]["used"], 0)
        self.assertEqual(st["buffer"]["free"], BUF)
        self.assertEqual(st["connection"]["bytes_allocated"],
                         3000 + 40 * 1024)
        self.assertEqual(st["pending"], [])
        # 两路各自累计的 TCP ACK 字节 = 各自发送字节
        for name in ("A", "B"):
            f = st["subflows"][name]
            self.assertEqual(f["bytes_acked"], f["bytes_sent"])

    def test_09_allocation_immutable_across_progress(self):
        self.register("件", 40 * 1024)
        seen = []
        st = self.s()
        seen.append(copy.deepcopy(st["artifacts"][0]["allocations"]))
        # 交错做 TCP ACK / DATA_ACK，期间持续分配新的 DSN
        for _ in range(10):
            st = self.s()
            a = st["subflows"]["A"]
            b = st["subflows"]["B"]
            if a["unacked_dsn_ranges"]:
                st = self.tcp_ack("A", a["send_nxt"]).json()
            if b["unacked_dsn_ranges"]:
                st = self.tcp_ack("B", b["send_nxt"]).json()
            if st["connection"]["sent_nxt"] > st["connection"]["data_ack"]:
                st = self.data_ack(st["connection"]["data_ack"] + MSS).json()
            seen.append(copy.deepcopy(st["artifacts"][0]["allocations"]))
        # 已出现过的分配前缀永不改变
        for prev, cur in zip(seen, seen[1:]):
            self.assertEqual(cur[:len(prev)], prev)
        # 全部分配之间 DSN 不重叠、按序递增
        allocs = seen[-1]
        dsn = INIT_DSN
        for a in allocs:
            self.assertEqual(a["dsn_range"][0], dsn)
            dsn = a["dsn_range"][1]
        # 段表标注制品与偏移，且偏移与分配一致
        for name in ("A", "B"):
            for seg in st["subflows"][name]["segments"]:
                self.assertEqual(seg["artifact"], "件")
                length = seg["dsn_range"][1] - seg["dsn_range"][0]
                self.assertEqual(
                    seg["offset_range"][1] - seg["offset_range"][0], length)

    def test_10_duplicate_data_ack_does_not_advance_artifact(self):
        self.register("件", 4096)
        st = self.s()
        st = self.tcp_ack("A", st["subflows"]["A"]["send_nxt"]).json()
        st = self.tcp_ack("B", st["subflows"]["B"]["send_nxt"]).json()
        st = self.data_ack(INIT_DSN + 2048).json()
        before = copy.deepcopy(st["artifacts"][0]["bytes_data_acked"])
        st = self.data_ack(INIT_DSN + 2048).json()
        self.assertEqual(st["artifacts"][0]["bytes_data_acked"], before)
        self.assertEqual(st["artifacts"][0]["bytes_data_acked"], 2048)

    def test_11_validation(self):
        r = self.register("   ", 100, expect_ok=False)
        self.assertEqual(r.status_code, 400)
        r = self.c.post("/api/mp/artifacts", json={"name": "零", "size": 0})
        self.assertEqual(r.status_code, 422)  # Pydantic 拒绝非正数
        self.register("件", 1024)
        r = self.register("件", 2048, expect_ok=False)
        self.assertEqual(r.status_code, 400)
        r = self.c.post("/api/mp/subflow/C/tcp-ack", json={"ack_no": 1})
        self.assertEqual(r.status_code, 404)
        # 每轮从空连接开始
        st = self.c.post("/api/mp/reset").json()
        self.assertEqual(st["artifacts"], [])
        self.assertEqual(st["connection"]["sent_nxt"], INIT_DSN)
        self.assertEqual(st["connection"]["alloc_nxt"], INIT_DSN)
        self.assertEqual(st["buffer"]["used"], 0)
        self.assertEqual(st["subflows"]["A"]["send_nxt"], 1000)
        self.assertEqual(st["subflows"]["B"]["send_nxt"], 2000)


if __name__ == "__main__":
    unittest.main(verbosity=2)
