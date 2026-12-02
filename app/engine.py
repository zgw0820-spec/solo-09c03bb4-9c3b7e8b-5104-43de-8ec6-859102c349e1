"""MPTCP 发送端演练引擎（应用级模拟，非内核 MPTCP）。

两级确认模型：
  1) 子流级 TCP ACK：累积确认某条子流自身 TCP 序号空间内的字节，
     仅释放该子流自己的发送窗口，并推进 snd_una。
  2) 连接级 DATA_ACK：累积确认数据序号（DSN），表示对端已经在
     MPTCP 层收齐对应数据。

正文（payload）字节回收条件（两级都满足）：
  某 DSN 区间收到覆盖它的 DATA_ACK，并且“所有发过该字节、当前在线”
  的子流都已经在 TCP 层确认过它，才可从 32 KiB 正文缓存中回收。
  断线子流不再持有缓存，其在途字节在断流瞬间交给另一路补发，
  补发复用原 payload 字节（引用计数，不复制）。
"""
from __future__ import annotations

from dataclasses import dataclass
from threading import Lock
from typing import Optional

BUFFER_LIMIT = 32 * 1024          # 正文缓存硬上限 32 KiB
DEFAULT_MSS = 2048                # 每段最大字节（演练粒度）
DEFAULT_WIN = 8 * 1024            # 每条子流初始发送窗口（4 段即占满）
INITIAL_DSN = 4000                # 连接初始数据序号
SUBFLOW_ISS = {"A": 1000, "B": 2000}  # 各子流各自的 TCP 初始序号


def merge_intervals(intervals: list[list[int]]) -> list[list[int]]:
    """合并 [start, end) 区间列表。"""
    if not intervals:
        return []
    out: list[list[int]] = []
    for start, end in sorted(intervals):
        if out and start <= out[-1][1]:
            if end > out[-1][1]:
                out[-1][1] = end
        else:
            out.append([start, end])
    return out


def subtract_intervals(covered: list[list[int]],
                       hole: list[list[int]]) -> list[list[int]]:
    """从 covered 中扣除 hole，返回剩余区间。"""
    result: list[list[int]] = []
    for cs, ce in covered:
        pieces = [[cs, ce]]
        for hs, he in hole:
            nxt: list[list[int]] = []
            for ps, pe in pieces:
                if he <= ps or hs >= pe:
                    nxt.append([ps, pe])
                else:
                    if hs > ps:
                        nxt.append([ps, min(hs, pe)])
                    if he < pe:
                        nxt.append([max(he, ps), pe])
            pieces = nxt
        result.extend(pieces)
    return merge_intervals(result)


@dataclass
class Segment:
    """一次子流发送记录（原始发送或补发）。"""
    kind: str                 # "data" 原始 | "retrans" 断线补发
    dsn_start: int
    dsn_end: int
    tcp_seq: int              # 该子流上的 TCP 起始序号
    tcp_end: int
    incarnation: int          # 所属子流代次（重连后 +1）
    origin: Optional[str] = None  # 补发时记录原属子流
    acked: bool = False

    def to_dict(self) -> dict:
        return {
            "kind": self.kind,
            "dsn_range": [self.dsn_start, self.dsn_end],
            "tcp_range": [self.tcp_seq, self.tcp_end],
            "incarnation": self.incarnation,
            "origin": self.origin,
            "acked": self.acked,
        }


class Subflow:
    def __init__(self, name: str, iss: int, window: int):
        self.name = name
        self.online = True
        self.incarnation = 1
        self.iss = iss                      # 当前代次的初始 TCP 序号
        self.send_nxt = iss                 # 下一个可用 TCP 序号
        self.snd_una = iss                  # 累计确认点
        self.window_limit = window          # 窗口大小（字节）
        self.bytes_sent = 0                 # 累计发送（含补发）
        self.bytes_acked = 0                # 累计获得 TCP ACK 的字节
        self.ack_events = 0                 # 收到的 TCP ACK 次数
        self.retrans_sent = 0               # 代发补发字节数
        self.segments: list[Segment] = []   # 当前代次的发送记录
        # 当前代次已发送、尚未被本路 TCP ACK 的 DSN 区间
        self.unacked_dsn: list[list[int]] = []

    @property
    def window_in_use(self) -> int:
        return self.send_nxt - self.snd_una

    @property
    def window_available(self) -> int:
        return max(0, self.window_limit - self.window_in_use)

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "online": self.online,
            "incarnation": self.incarnation,
            "iss": self.iss,
            "send_nxt": self.send_nxt,
            "snd_una": self.snd_una,
            "window_limit": self.window_limit,
            "window_in_use": self.window_in_use,
            "window_available": self.window_available,
            "bytes_sent": self.bytes_sent,
            "bytes_acked": self.bytes_acked,
            "ack_events": self.ack_events,
            "retrans_sent": self.retrans_sent,
            "unacked_dsn_ranges": merge_intervals(
                [list(x) for x in self.unacked_dsn]
            ),
            "segments": [s.to_dict() for s in self.segments],
        }


class MptcpEngine:
    def __init__(self) -> None:
        self.lock = Lock()
        self.reset_locked()

    # ------------------------------------------------------------------
    def reset_locked(self) -> None:
        self.mss = DEFAULT_MSS
        self.write_nxt = INITIAL_DSN     # 下一个待写入 DSN
        self.data_ack_point = INITIAL_DSN  # 连接级 DATA_ACK 累计点
        self.reclaim_base = INITIAL_DSN  # 已回收（可丢弃 payload）到哪
        # payload 引用计数：ref_count[dsn] = 持有该字节的在线子流数
        # （尚未被任何在线子流发送的待发字节计数为 0）
        self.payload: dict[int, int] = {}
        self.pending: list[list[int]] = []          # 待发 DSN 区间
        self.retrans_queue: list[list[int]] = []    # 断线待补发区间
        # 补发区间起点 -> 原属子流名（演练规模小，顺序消费即可）
        self.retrans_origin: dict[int, str] = {}
        self.subflows: dict[str, Subflow] = {
            "A": Subflow("A", SUBFLOW_ISS["A"], DEFAULT_WIN),
            "B": Subflow("B", SUBFLOW_ISS["B"], DEFAULT_WIN),
        }
        self.seg_counter = 0               # 全局段计数，决定轮转起点
        self.events: list[dict] = []
        self.bytes_written = 0
        self.bytes_data_acked = 0
        self.bytes_reclaimed = 0
        self.data_ack_events = 0

    def reset(self) -> dict:
        with self.lock:
            self.reset_locked()
            self._log("reset", "演练状态已重置")
            return self.state_locked()

    # ------------------------------------------------------------------
    def _log(self, kind: str, message: str) -> None:
        self.events.append({"id": len(self.events) + 1,
                            "kind": kind, "message": message})
        if len(self.events) > 300:
            self.events = self.events[-300:]

    def _buffer_used(self) -> int:
        return len(self.payload)

    def _buffer_free(self) -> int:
        return BUFFER_LIMIT - self._buffer_used()

    def _online_flows(self) -> list[Subflow]:
        return [f for f in self.subflows.values() if f.online]

    # ------------------------------------------------------------------
    def write(self, size: int) -> dict:
        """向制品缓存分段写入 size 字节（复用原字节，余量不足则拒绝）。"""
        if not isinstance(size, int) or size <= 0:
            raise ValueError("size 必须为正整数")
        with self.lock:
            free = self._buffer_free()
            if size > free:
                raise RuntimeError(
                    f"正文缓存余量不足：需要 {size} B，仅剩 {free} B"
                    f"（上限 {BUFFER_LIMIT} B）"
                )
            start = self.write_nxt
            end = start + size
            for dsn in range(start, end):
                self.payload[dsn] = 0
            self.pending = merge_intervals(self.pending + [[start, end]])
            self.write_nxt = end
            self.bytes_written += size
            self._log("write", f"写入制品 {size} B，DSN [{start},{end})")
            self._pump_locked()
            return self.state_locked()

    # ------------------------------------------------------------------
    def _take_pending(self, budget: int) -> Optional[list[int]]:
        """从待发队列取最多 budget 字节，返回 [start,end)。"""
        if not self.pending or budget <= 0:
            return None
        start, end = self.pending[0]
        take = min(budget, end - start, self.mss)
        seg = [start, start + take]
        if start + take == end:
            self.pending.pop(0)
        else:
            self.pending[0][0] = start + take
        return seg

    def _take_retrans(self, budget: int) -> Optional[list[int]]:
        if not self.retrans_queue or budget <= 0:
            return None
        start, end = self.retrans_queue[0]
        take = min(budget, end - start, self.mss)
        seg = [start, start + take]
        if start + take == end:
            self.retrans_queue.pop(0)
        else:
            self.retrans_queue[0][0] = start + take
        return seg

    def _send_segment(self, flow: Subflow, dsn_range: list[int],
                      kind: str, origin: Optional[str]) -> None:
        start, end = dsn_range
        length = end - start
        tcp_seq = flow.send_nxt
        seg = Segment(
            kind=kind,
            dsn_start=start, dsn_end=end,
            tcp_seq=tcp_seq, tcp_end=tcp_seq + length,
            incarnation=flow.incarnation, origin=origin,
        )
        flow.segments.append(seg)
        flow.send_nxt += length
        flow.bytes_sent += length
        flow.unacked_dsn = merge_intervals(flow.unacked_dsn + [[start, end]])
        # 复用原 payload 字节：引用计数 +1，不复制数据
        for dsn in range(start, end):
            # 待发字节计数为 0；已在途字节计数 >= 1；
            # 补发场景下原字节可能刚被断线路释放，这里重新持有
            self.payload[dsn] = self.payload.get(dsn, 0) + 1
        if kind == "retrans":
            flow.retrans_sent += length
            self._log(
                "retrans",
                f"子流 {flow.name} 补发原 {origin} 路 DSN "
                f"[{start},{end})（{length} B），TCP 序号 "
                f"[{tcp_seq},{tcp_seq + length}) 走 {flow.name} 自己的窗口",
            )
        else:
            self._log(
                "send",
                f"子流 {flow.name} 发送 DSN [{start},{end})（{length} B），"
                f"TCP 序号 [{tcp_seq},{tcp_seq + length})",
            )

    def _pump_locked(self) -> None:
        """尽力调度：补发优先于新数据，在线子流间轮转，受各自窗口约束。

        每一轮完整扫过所有在线子流；只要本轮有任意一次成功发送就继续，
        避免“某一路窗口满”被误判为全部不可发而饿死其他子流。
        轮转起点由 rr_cursor 跨调用保持，保证多次写入间真正轮流发车。
        """
        def drain(queue_take: str, kind: str) -> None:
            queue = (self.retrans_queue if queue_take == "retrans"
                     else self.pending)
            # 外层循环：只要上一轮有发送就继续，直到整轮无进展
            while queue:
                flows = self._online_flows()
                if not flows:
                    return
                n = len(flows)
                # 每轮都按当前全局段计数重算轮转起点，
                # 保证跨多次 write/pump 调用仍严格 A、B、A、B...
                start = self.seg_counter % n
                progressed = False
                # 内层：从轮转起点完整扫过所有在线子流
                for i in range(n):
                    if not queue:
                        break
                    flow = flows[(start + i) % n]
                    if queue_take == "retrans":
                        seg = self._take_retrans(
                            min(flow.window_available, self.mss))
                    else:
                        seg = self._take_pending(
                            min(flow.window_available, self.mss))
                    if seg is None:
                        continue
                    origin = (self.retrans_origin.get(seg[0], "?")
                              if kind == "retrans" else None)
                    self._send_segment(flow, seg, kind, origin)
                    self.seg_counter += 1
                    progressed = True
                if not progressed:
                    return  # 所有在线路都发不动（窗口满/无余量）

        # 补发优先于新数据
        drain("retrans", "retrans")
        drain("pending", "data")

    # ------------------------------------------------------------------
    def disconnect(self, name: str) -> dict:
        """断开一路：在途未获 DATA_ACK 的区间移交另一路补发。"""
        with self.lock:
            flow = self._get_flow(name)
            if not flow.online:
                raise RuntimeError(f"子流 {name} 已处于断开状态")
            # 只移交尚未获得连接级 DATA_ACK 的在途区间：
            # 从在途集合中扣除 [INITIAL_DSN, data_ack_point) 已确认部分
            handed = subtract_intervals(
                merge_intervals([list(x) for x in flow.unacked_dsn]),
                [[INITIAL_DSN, self.data_ack_point]],
            )
            flow.online = False
            # 断线子流释放其持有的 payload 引用与窗口占用。
            # 已移交补发路的字节会在补发时重新计数；
            # 已获 DATA_ACK 的字节随后由 _reclaim_locked 统一回收。
            for s, e in flow.unacked_dsn:
                for dsn in range(s, e):
                    if dsn in self.payload:
                        self.payload[dsn] -= 1
                        if self.payload[dsn] <= 0:
                            del self.payload[dsn]
            flow.unacked_dsn = []
            if handed:
                self.retrans_queue = merge_intervals(
                    self.retrans_queue + handed
                )
                for s, e in handed:
                    self.retrans_origin[s] = name
                self._log(
                    "disconnect",
                    f"子流 {name} 断开，{sum(e - s for s, e in handed)} B "
                    f"在途且未获 DATA_ACK 的区间 "
                    f"{handed} 移交在线子流补发（DSN 沿用原值）",
                )
            else:
                self._log("disconnect",
                          f"子流 {name} 断开，无需要补发的在途字节")
            self._pump_locked()
            self._reclaim_locked()
            return self.state_locked()

    def reconnect(self, name: str, new_iss: Optional[int] = None) -> dict:
        with self.lock:
            flow = self._get_flow(name)
            if flow.online:
                raise RuntimeError(f"子流 {name} 已在线，无需重连")
            flow.incarnation += 1
            if new_iss is None:
                new_iss = flow.send_nxt + 10000
            flow.iss = new_iss
            flow.send_nxt = new_iss
            flow.snd_una = new_iss
            flow.segments = []
            flow.unacked_dsn = []
            flow.online = True
            self._log("reconnect",
                      f"子流 {name} 重连（第 {flow.incarnation} 代），"
                      f"新 TCP 初始序号 {new_iss}，窗口重置 "
                      f"{flow.window_limit} B")
            self._pump_locked()
            self._reclaim_locked()
            return self.state_locked()

    # ------------------------------------------------------------------
    def tcp_ack(self, name: str, ack_no: int) -> dict:
        """子流级累积 TCP ACK：只释放该路自己的窗口。"""
        with self.lock:
            flow = self._get_flow(name)
            if not flow.online:
                raise RuntimeError(f"子流 {name} 不在线，无法接收 TCP ACK")
            if not (flow.snd_una <= ack_no <= flow.send_nxt):
                raise ValueError(
                    f"TCP ACK {ack_no} 越界：应在 "
                    f"[{flow.snd_una}, {flow.send_nxt}] 之内"
                )
            if ack_no == flow.snd_una:
                self._log("ack",
                          f"子流 {name} 收到重复 TCP ACK={ack_no}，窗口无变化")
                return self.state_locked()
            delta = ack_no - flow.snd_una
            flow.snd_una = ack_no
            flow.bytes_acked += delta
            flow.ack_events += 1
            # 标记当前代次中被覆盖的段，并据段表重建未确认 DSN 集合
            # （不能直接做区间差：原始分段边界与 ACK 边界未必对齐，
            #  集合差会产生碎片，污染后续缓存回收判定）
            for seg in flow.segments:
                if (not seg.acked
                        and seg.incarnation == flow.incarnation
                        and seg.tcp_end <= ack_no):
                    seg.acked = True
            flow.unacked_dsn = merge_intervals(
                [[s.dsn_start, s.dsn_end]
                 for s in flow.segments
                 if not s.acked and s.incarnation == flow.incarnation]
            )
            self._log(
                "ack",
                f"子流 {name} TCP ACK -> {ack_no}（本次确认 {delta} B，"
                f"窗口余量恢复到 {flow.window_available} B）",
            )
            # 窗口空出后可能允许继续发送/补发
            self._pump_locked()
            self._reclaim_locked()
            return self.state_locked()

    def data_ack(self, ack_dsn: int) -> dict:
        """连接级 DATA_ACK：累积确认 DSN，配合各路 TCP 确认后回收缓存。"""
        with self.lock:
            if not (self.data_ack_point <= ack_dsn <= self.write_nxt):
                raise ValueError(
                    f"DATA_ACK {ack_dsn} 越界：应在 "
                    f"[{self.data_ack_point}, {self.write_nxt}] 之内"
                )
            if ack_dsn == self.data_ack_point:
                self._log("data_ack",
                          f"重复 DATA_ACK={ack_dsn}，无新确认")
                return self.state_locked()
            delta = ack_dsn - self.data_ack_point
            self.data_ack_point = ack_dsn
            self.data_ack_events += 1
            self.bytes_data_acked += delta
            self._log("data_ack",
                      f"连接 DATA_ACK -> {ack_dsn}（本次确认 {delta} B DSN）")
            # DATA_ACK 后一些断线移交区间可能已不需要补发
            if self.retrans_queue:
                self.retrans_queue = subtract_intervals(
                    self.retrans_queue, [[INITIAL_DSN, ack_dsn]]
                )
            self._pump_locked()
            self._reclaim_locked()
            return self.state_locked()

    # ------------------------------------------------------------------
    def _reclaim_locked(self) -> None:
        """两级确认回收。

        可回收条件（两者皆备）：
          1. DSN 已被连接级 DATA_ACK 覆盖；
          2. 没有任何“在线且发过它”的子流仍把它挂在 TCP 在途集合里
             （即每一条发过该字节的在线子流都已 TCP 确认）。
        断线子流在 disconnect 时已释放持有，不参与阻挡。
        reclaim_base 记录从头开始的连续回收点，用于页面展示。
        """
        if self.reclaim_base >= self.data_ack_point:
            return
        # 在线子流尚未 TCP 确认的 DSN 总集合（二级确认未齐的部分）
        online_unacked: list[list[int]] = []
        for flow in self._online_flows():
            online_unacked.extend(list(x) for x in flow.unacked_dsn)
        blocked = merge_intervals(online_unacked)
        # 在整个 DATA_ACK 覆盖窗口内、不被任何在线在途区间挡住的部分。
        # 注意起点用 INITIAL_DSN 而非 reclaim_base：待发字节（未被任何
        # 子流发送、引用计数为 0）可能排在在途字节之后，若只从回收点
        # 向后扫会漏掉它们，造成缓存永久泄漏。
        reclaimable = subtract_intervals(
            [[INITIAL_DSN, self.data_ack_point]], blocked
        )
        reclaimed = 0
        for s, e in reclaimable:
            for dsn in range(s, e):
                if dsn in self.payload:
                    del self.payload[dsn]
                    reclaimed += 1
        # 连续回收点：沿数据序号推进，直到遇到仍在缓存中的字节
        dsn = self.reclaim_base
        while dsn < self.data_ack_point and dsn not in self.payload:
            dsn += 1
        self.reclaim_base = dsn
        if reclaimed:
            self.bytes_reclaimed += reclaimed
            self._log(
                "reclaim",
                f"两级确认齐备，回收正文 {reclaimed} B，"
                f"缓存余量 {self._buffer_free()} B，"
                f"连续回收点推进至 DSN {self.reclaim_base}",
            )

    # ------------------------------------------------------------------
    def _get_flow(self, name: str) -> Subflow:
        if name not in self.subflows:
            raise KeyError(f"未知子流：{name}（仅支持 A / B）")
        return self.subflows[name]

    def state_locked(self) -> dict:
        return {
            "config": {
                "buffer_limit": BUFFER_LIMIT,
                "mss": self.mss,
                "initial_dsn": INITIAL_DSN,
            },
            "connection": {
                "write_nxt": self.write_nxt,
                "data_ack": self.data_ack_point,
                "reclaim_base": self.reclaim_base,
                "bytes_written": self.bytes_written,
                "bytes_data_acked": self.bytes_data_acked,
                "bytes_reclaimed": self.bytes_reclaimed,
                "data_ack_events": self.data_ack_events,
            },
            "buffer": {
                "used": self._buffer_used(),
                "free": self._buffer_free(),
                "limit": BUFFER_LIMIT,
            },
            "pending_ranges": merge_intervals(
                [list(x) for x in self.pending]
            ),
            "retrans_queue": merge_intervals(
                [list(x) for x in self.retrans_queue]
            ),
            "subflows": {k: v.to_dict()
                         for k, v in self.subflows.items()},
            "events": list(reversed(self.events[-80:])),
        }

    def state(self) -> dict:
        with self.lock:
            return self.state_locked()
