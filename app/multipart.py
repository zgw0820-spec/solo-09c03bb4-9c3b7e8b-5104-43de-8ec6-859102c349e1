"""应用层分片复用（多制品共用一条 MPTCP 连接）演练引擎。

与 ``app.engine`` 的单制品演练相互独立：本模式每轮从空连接开始，A/B
两路始终在线，可随时登记任意大小的制品（可超过 32 KiB），由发送端把
未分配完的制品按“片”轮流映射到全局 DSN 区间。

核心规则：
  * 每次分配最多一个 MSS，同一制品内偏移严格递增；
  * DSN 区间一经分配即固定归属（登记在 ``Artifact.allocations``），
    后续只允许按原归属发送，不得改换归属；
  * 正文缓存与单制品演练共用同一 32 KiB 上限，按原两级确认回收：
      1) 连接级 DATA_ACK 覆盖该 DSN；
      2) 发送过该字节的在线子流已在 TCP 层确认（按段末）。
  * 缓存与发送窗口有余量时自动继续分配/发送；只有一件制品待发时，
    仍会把它的分片分给两路可用窗口，而不是只压在一路上；
  * TCP ACK 必须落在段末；DATA_ACK 允许落在段内，但必须落在“连续
    已发 DSN”之内，越过已发前沿的确认整单拒绝且不改变任何状态；
    重复确认不增加进度。
"""
from __future__ import annotations

from dataclasses import dataclass
from threading import Lock
from typing import Optional

from .engine import (
    BUFFER_LIMIT,
    DEFAULT_MSS,
    DEFAULT_WIN,
    INITIAL_DSN,
    SUBFLOW_ISS,
    merge_intervals,
    subtract_intervals,
)


@dataclass
class Allocation:
    """一段固定归属的 DSN 分配（一片）。"""

    artifact: str
    offset_start: int
    offset_end: int
    dsn_start: int
    dsn_end: int

    @property
    def length(self) -> int:
        return self.dsn_end - self.dsn_start

    def to_dict(self) -> dict:
        return {
            "artifact": self.artifact,
            "offset_range": [self.offset_start, self.offset_end],
            "dsn_range": [self.dsn_start, self.dsn_end],
        }


@dataclass
class MpSegment:
    """子流上的一个 TCP 段。"""

    dsn_start: int
    dsn_end: int
    tcp_seq: int
    tcp_end: int
    incarnation: int
    artifact: str
    offset_start: int
    offset_end: int
    acked: bool = False

    def to_dict(self) -> dict:
        return {
            "dsn_range": [self.dsn_start, self.dsn_end],
            "tcp_range": [self.tcp_seq, self.tcp_end],
            "incarnation": self.incarnation,
            "artifact": self.artifact,
            "offset_range": [self.offset_start, self.offset_end],
            "acked": self.acked,
        }


class Artifact:
    def __init__(self, name: str, size: int):
        self.name = name
        self.size = size
        self.allocations: list[Allocation] = []  # 按 DSN 递增追加
        self.bytes_allocated = 0
        self.bytes_sent = 0

    def acked_bytes(self, ack_point: int) -> int:
        """被连接级 DATA_ACK 覆盖的字节数（可落在片内）。"""
        total = 0
        for al in self.allocations:
            if al.dsn_start >= ack_point:
                break
            total += min(al.dsn_end, ack_point) - al.dsn_start
        return total

    def status(self, ack_point: int) -> str:
        acked = self.acked_bytes(ack_point)
        if acked >= self.size:
            return "已完成"
        if self.bytes_allocated < self.size:
            return "待分配"
        if self.bytes_sent < self.size:
            return "已分配待发"
        return "已发完待确认"

    def to_dict(self, ack_point: int) -> dict:
        acked = self.acked_bytes(ack_point)
        return {
            "name": self.name,
            "size": self.size,
            "bytes_allocated": self.bytes_allocated,
            "bytes_sent": self.bytes_sent,
            "bytes_data_acked": acked,
            "remaining_unallocated": self.size - self.bytes_allocated,
            "pending_unsent": self.bytes_allocated - self.bytes_sent,
            "status": self.status(ack_point),
            "allocations": [a.to_dict() for a in self.allocations],
        }


class MpSubflow:
    def __init__(self, name: str, iss: int, window: int):
        self.name = name
        self.online = True                 # 本模式两路始终保持在线
        self.incarnation = 1
        self.iss = iss
        self.send_nxt = iss
        self.snd_una = iss
        self.window_limit = window
        self.bytes_sent = 0
        self.bytes_acked = 0
        self.ack_events = 0
        self.segments: list[MpSegment] = []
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
            "unacked_dsn_ranges": merge_intervals(
                [list(x) for x in self.unacked_dsn]
            ),
            "segments": [s.to_dict() for s in self.segments],
        }


class MultipartEngine:
    """多制品、应用层分片复用的发送端模型。"""

    def __init__(self) -> None:
        self.lock = Lock()
        self._reset_locked()

    # ------------------------------------------------------------------
    def _reset_locked(self) -> None:
        self.mss = DEFAULT_MSS
        self.alloc_nxt = INITIAL_DSN
        self.sent_nxt = INITIAL_DSN       # 连续已发 DSN 前沿
        self.data_ack_point = INITIAL_DSN
        self.reclaim_base = INITIAL_DSN
        # payload[dsn] = 持有该字节的在线子流数；待发字节计数为 0
        self.payload: dict[int, int] = {}
        self.pending: list[Allocation] = []      # 按 DSN 递增的待发片
        self.artifacts: dict[str, Artifact] = {}
        self.artifact_order: list[str] = []
        self.alloc_cursor = 0              # 轮流分配起点（制品下标）
        self.send_cursor = 0               # 轮流发车起点（子流下标）
        self.subflows: dict[str, MpSubflow] = {
            "A": MpSubflow("A", SUBFLOW_ISS["A"], DEFAULT_WIN),
            "B": MpSubflow("B", SUBFLOW_ISS["B"], DEFAULT_WIN),
        }
        self.events: list[dict] = []
        self.bytes_allocated = 0
        self.bytes_sent = 0
        self.bytes_data_acked = 0
        self.bytes_reclaimed = 0
        self.data_ack_events = 0

    def reset(self) -> dict:
        """开始新一轮：清空连接、缓存、制品与两路序号。"""
        with self.lock:
            self._reset_locked()
            self._log("reset", "新一轮开始：连接为空，两路在线，DSN 从 "
                      f"{INITIAL_DSN} 起")
            return self.state_locked()

    # ------------------------------------------------------------------
    def _log(self, kind: str, message: str) -> None:
        self.events.append({"id": len(self.events) + 1,
                            "kind": kind, "message": message})
        if len(self.events) > 400:
            self.events = self.events[-400:]

    def _buffer_used(self) -> int:
        return len(self.payload)

    def _buffer_free(self) -> int:
        return BUFFER_LIMIT - self._buffer_used()

    # ------------------------------------------------------------------
    def register_artifact(self, name: str, size: int) -> dict:
        """随时登记一件制品（只登记元数据，不预占正文缓存）。"""
        if not isinstance(name, str):
            raise ValueError("制品名称必须是字符串")
        name = name.strip()
        if not name:
            raise ValueError("制品名称不能为空")
        if len(name) > 64:
            raise ValueError("制品名称最长 64 个字符")
        if not isinstance(size, int) or size <= 0:
            raise ValueError("制品总字节数必须为正整数")
        with self.lock:
            if name in self.artifacts:
                raise ValueError(f"制品名称重复：{name}")
            self.artifacts[name] = Artifact(name, size)
            self.artifact_order.append(name)
            self._log(
                "artifact",
                f"登记制品「{name}」总长 {size} B"
                f"（{size / 1024:.1f} KiB），可随时参与分片轮转",
            )
            self._advance_locked()
            return self.state_locked()

    # ------------------------------------------------------------------
    def _next_artifact_index(self) -> Optional[int]:
        """从轮转游标起找到下一件尚未分配完的制品。"""
        n = len(self.artifact_order)
        if n == 0:
            return None
        for i in range(n):
            idx = (self.alloc_cursor + i) % n
            art = self.artifacts[self.artifact_order[idx]]
            if art.bytes_allocated < art.size:
                return idx
        return None

    def _allocate_locked(self) -> None:
        """在正文缓存余量内，按制品轮流分配新的 DSN 区间。

        每片至多一个 MSS；同一制品按偏移递增追加；区间一经分配归属固定
        （这里登记在 ``Artifact.allocations``，之后只允许发送，不再改归属）。
        分配只是把字节放进待发缓存（引用计数 0），是否立刻发出由窗口决定。
        """
        while True:
            free = self._buffer_free()
            if free <= 0:
                return
            idx = self._next_artifact_index()
            if idx is None:
                return
            name = self.artifact_order[idx]
            art = self.artifacts[name]
            take = min(self.mss, art.size - art.bytes_allocated, free)
            start_off = art.bytes_allocated
            alloc = Allocation(
                artifact=name,
                offset_start=start_off,
                offset_end=start_off + take,
                dsn_start=self.alloc_nxt,
                dsn_end=self.alloc_nxt + take,
            )
            art.allocations.append(alloc)
            art.bytes_allocated += take
            # 待发队列放副本：发送时可把一片按窗口余量拆成更短的 TCP 段，
            # 但制品侧的分配归属（allocations）保持原样、不再改换。
            self.pending.append(Allocation(
                artifact=alloc.artifact,
                offset_start=alloc.offset_start,
                offset_end=alloc.offset_end,
                dsn_start=alloc.dsn_start,
                dsn_end=alloc.dsn_end,
            ))
            for dsn in range(alloc.dsn_start, alloc.dsn_end):
                self.payload[dsn] = 0
            self.alloc_nxt += take
            self.bytes_allocated += take
            self.alloc_cursor = (idx + 1) % len(self.artifact_order)
            self._log(
                "alloc",
                f"分配「{name}」偏移 [{alloc.offset_start},"
                f"{alloc.offset_end}) 到 DSN [{alloc.dsn_start},"
                f"{alloc.dsn_end})（{take} B，归属固定）",
            )

    def _pump_locked(self) -> None:
        """把待发片按 FIFO 交给有余量窗口的在线子流，两路轮转。

        每次只取该路窗口放得下的字节数（至多 MSS）；因此半满窗口也能
        利用，只有一件制品待发时，它的连续分片照样分给 A、B 两路。
        """
        while self.pending:
            flows = [self.subflows["A"], self.subflows["B"]]
            n = len(flows)
            start = self.send_cursor
            progressed = False
            for i in range(n):
                if not self.pending:
                    break
                idx = (start + i) % n
                flow = flows[idx]
                head = self.pending[0]
                length = head.dsn_end - head.dsn_start
                if flow.window_available <= 0:
                    continue
                take = min(flow.window_available, length, self.mss)
                alloc = Allocation(
                    artifact=head.artifact,
                    offset_start=head.offset_start,
                    offset_end=head.offset_start + take,
                    dsn_start=head.dsn_start,
                    dsn_end=head.dsn_start + take,
                )
                if take == length:
                    self.pending.pop(0)
                else:
                    # 只从待发队列前移；制品侧的 DSN 归属保持不变
                    head.offset_start += take
                    head.dsn_start += take
                self._send_segment(flow, alloc)
                self.send_cursor = (idx + 1) % n
                progressed = True
            if not progressed:
                return  # 两路都没有窗口余量

    def _send_segment(self, flow: MpSubflow, alloc: Allocation) -> None:
        length = alloc.length
        # 发送严格遵循分配顺序，连续已发 DSN 前沿才能简单递增
        if alloc.dsn_start != self.sent_nxt:
            raise RuntimeError(
                f"内部错误：发送顺序与 DSN 顺序不一致 "
                f"({alloc.dsn_start} != {self.sent_nxt})"
            )
        tcp_seq = flow.send_nxt
        seg = MpSegment(
            dsn_start=alloc.dsn_start,
            dsn_end=alloc.dsn_end,
            tcp_seq=tcp_seq,
            tcp_end=tcp_seq + length,
            incarnation=flow.incarnation,
            artifact=alloc.artifact,
            offset_start=alloc.offset_start,
            offset_end=alloc.offset_end,
        )
        flow.segments.append(seg)
        flow.send_nxt += length
        flow.bytes_sent += length
        flow.unacked_dsn = merge_intervals(
            flow.unacked_dsn + [[alloc.dsn_start, alloc.dsn_end]]
        )
        art = self.artifacts[alloc.artifact]
        art.bytes_sent += length
        self.bytes_sent += length
        self.sent_nxt += length
        for dsn in range(alloc.dsn_start, alloc.dsn_end):
            self.payload[dsn] = self.payload.get(dsn, 0) + 1
        self._log(
            "send",
            f"子流 {flow.name} 发送「{alloc.artifact}」偏移 "
            f"[{alloc.offset_start},{alloc.offset_end})，DSN "
            f"[{alloc.dsn_start},{alloc.dsn_end})，TCP 序号 "
            f"[{tcp_seq},{tcp_seq + length})",
        )

    def _advance_locked(self) -> None:
        """回收 -> 在缓存余量内续分配 -> 在窗口余量内续发。"""
        self._reclaim_locked()
        self._allocate_locked()
        self._pump_locked()

    # ------------------------------------------------------------------
    def tcp_ack(self, name: str, ack_no: int) -> dict:
        """子流级 TCP ACK：必须落在某个已发段的段末。"""
        with self.lock:
            flow = self._get_flow(name)
            if not (flow.snd_una <= ack_no <= flow.send_nxt):
                raise ValueError(
                    f"TCP ACK {ack_no} 越界：应在 "
                    f"[{flow.snd_una}, {flow.send_nxt}] 之内"
                )
            if ack_no == flow.snd_una:
                # 重复确认：只留痕，不推进任何进度
                self._log("ack",
                          f"子流 {name} 重复 TCP ACK={ack_no}，无进度变化")
                return self.state_locked()
            # “按段末提交”：ACK 必须等于某个未确认段的 tcp_end
            valid_ends = {
                seg.tcp_end
                for seg in flow.segments
                if seg.incarnation == flow.incarnation
                and seg.tcp_end > flow.snd_una
            }
            if ack_no not in valid_ends:
                raise ValueError(
                    f"TCP ACK {ack_no} 未落在段末：可选段末为 "
                    f"{sorted(valid_ends)}"
                )
            delta = ack_no - flow.snd_una
            flow.snd_una = ack_no
            flow.bytes_acked += delta
            flow.ack_events += 1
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
                f"子流 {name} TCP ACK -> {ack_no}（段末，本次确认 {delta} B，"
                f"窗口余量恢复到 {flow.window_available} B）",
            )
            self._advance_locked()
            return self.state_locked()

    def data_ack(self, ack_dsn: int) -> dict:
        """连接级 DATA_ACK：必须落在连续已发 DSN 之内，可落在段内。"""
        with self.lock:
            if ack_dsn < self.data_ack_point:
                raise ValueError(
                    f"DATA_ACK {ack_dsn} 小于当前确认点 "
                    f"{self.data_ack_point}，拒绝且保持状态不变"
                )
            if not (self.data_ack_point <= ack_dsn <= self.sent_nxt):
                raise ValueError(
                    f"DATA_ACK {ack_dsn} 越过连续已发 DSN 前沿 "
                    f"{self.sent_nxt}（分配前沿 {self.alloc_nxt} 中的未发"
                    f"字节不能确认），拒绝且保持状态不变"
                )
            if ack_dsn == self.data_ack_point:
                self._log("data_ack",
                          f"重复 DATA_ACK={ack_dsn}，无进度变化")
                return self.state_locked()
            delta = ack_dsn - self.data_ack_point
            self.data_ack_point = ack_dsn
            self.data_ack_events += 1
            self.bytes_data_acked += delta
            self._log(
                "data_ack",
                f"连接 DATA_ACK -> {ack_dsn}（本次确认 {delta} B，"
                f"连续已发前沿 {self.sent_nxt}）",
            )
            self._advance_locked()
            return self.state_locked()

    # ------------------------------------------------------------------
    def _reclaim_locked(self) -> None:
        """两级确认回收：DATA_ACK 覆盖且无在线子流仍 TCP 在途。"""
        if self.reclaim_base >= self.data_ack_point:
            return
        online_unacked: list[list[int]] = []
        for flow in self.subflows.values():
            if flow.online:
                online_unacked.extend(list(x) for x in flow.unacked_dsn)
        blocked = merge_intervals(online_unacked)
        reclaimable = subtract_intervals(
            [[INITIAL_DSN, self.data_ack_point]], blocked
        )
        reclaimed = 0
        for s, e in reclaimable:
            for dsn in range(s, e):
                if dsn in self.payload:
                    del self.payload[dsn]
                    reclaimed += 1
        dsn = self.reclaim_base
        while dsn < self.data_ack_point and dsn not in self.payload:
            dsn += 1
        self.reclaim_base = dsn
        if reclaimed:
            self.bytes_reclaimed += reclaimed
            self._log(
                "reclaim",
                f"两级确认齐备，回收正文 {reclaimed} B，缓存余量 "
                f"{self._buffer_free()} B，连续回收点推进至 DSN "
                f"{self.reclaim_base}",
            )

    # ------------------------------------------------------------------
    def _get_flow(self, name: str) -> MpSubflow:
        name = name.upper()
        if name not in self.subflows:
            raise KeyError(f"未知子流：{name}（仅支持 A / B）")
        return self.subflows[name]

    def state_locked(self) -> dict:
        return {
            "mode": "multipart",
            "config": {
                "buffer_limit": BUFFER_LIMIT,
                "mss": self.mss,
                "initial_dsn": INITIAL_DSN,
            },
            "connection": {
                "alloc_nxt": self.alloc_nxt,
                "sent_nxt": self.sent_nxt,
                "data_ack": self.data_ack_point,
                "reclaim_base": self.reclaim_base,
                "bytes_allocated": self.bytes_allocated,
                "bytes_sent": self.bytes_sent,
                "bytes_data_acked": self.bytes_data_acked,
                "bytes_reclaimed": self.bytes_reclaimed,
                "data_ack_events": self.data_ack_events,
                "artifact_count": len(self.artifact_order),
            },
            "buffer": {
                "used": self._buffer_used(),
                "free": self._buffer_free(),
                "limit": BUFFER_LIMIT,
            },
            "artifacts": [
                self.artifacts[name].to_dict(self.data_ack_point)
                for name in self.artifact_order
            ],
            "pending": [a.to_dict() for a in self.pending],
            "subflows": {k: v.to_dict()
                         for k, v in self.subflows.items()},
            "events": list(reversed(self.events[-100:])),
        }

    def state(self) -> dict:
        with self.lock:
            return self.state_locked()
