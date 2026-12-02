#!/usr/bin/env python3
"""通过真实 HTTP 接口演练：两级确认交错下的断线补发。

用法：
  .venv/bin/python scripts/demo_http.py            # 默认 http://127.0.0.1:8000
  .venv/bin/python scripts/demo_http.py http://host:port

仅使用标准库，不依赖第三方包。
"""
from __future__ import annotations

import json
import sys
import urllib.request
import urllib.error

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
MSS = 2048


def call(method: str, path: str, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        detail = json.loads(e.read()).get("detail")
        raise SystemExit(f"[HTTP {e.code}] {method} {path}: {detail}") from e


def show(title, st):
    a, b = st["subflows"]["A"], st["subflows"]["B"]
    print(f"\n=== {title} ===")
    print(f"  缓存 used={st['buffer']['used']:>6} free={st['buffer']['free']:>6} "
          f"| DATA_ACK={st['connection']['data_ack']} "
          f"reclaim_base={st['connection']['reclaim_base']}")
    print(f"  A[{'在线' if a['online'] else '断开'}] sent={a['bytes_sent']:>6} "
          f"acked={a['bytes_acked']:>6} win_avail={a['window_available']:>5} "
          f"在途DSN={a['unacked_dsn_ranges']}")
    print(f"  B[{'在线' if b['online'] else '断开'}] sent={b['bytes_sent']:>6} "
          f"acked={b['bytes_acked']:>6} win_avail={b['window_available']:>5} "
          f"在途DSN={b['unacked_dsn_ranges']}")
    print(f"  pending={st['pending_ranges']} retrans_queue={st['retrans_queue']}")


def main():
    call("POST", "/api/reset")
    print(f"目标服务：{BASE}")

    # 1) 连写 8 段共 16 KiB，A/B 轮转自动发送，各占满 8 KiB 窗口
    for _ in range(8):
        st = call("POST", "/api/write", {"size": MSS})
    show("1) 写入 16 KiB（8 段），两路轮转发送", st)

    # 2) 连接级 DATA_ACK 先到 10240（此时无任何 TCP ACK）
    st = call("POST", "/api/data-ack", {"ack_dsn": 10240})
    show("2) DATA_ACK -> 10240（尚无 TCP ACK，预期零回收）", st)
    assert st["connection"]["reclaim_base"] == 4000, "只有 DATA_ACK 不应回收"

    # 3) A 路 TCP ACK 自己前两段（A 自己的序号空间 1000 起）
    st = call("POST", "/api/subflow/A/tcp-ack", {"ack_no": 5096})
    show("3) A 路 TCP ACK -> 5096（两级齐备部分才回收）", st)
    assert st["connection"]["bytes_reclaimed"] == 2 * MSS

    # 4) 断开 A：未获 DATA_ACK 的在途区间移交，B 窗口满 -> 排队
    st = call("POST", "/api/subflow/A/disconnect")
    show("4) 断开 A（在途未确认区间移交 B，B 窗口满先排队）", st)
    assert st["retrans_queue"] == [[12192, 14240], [16288, 18336]]
    assert st["subflows"]["B"]["retrans_sent"] == 0

    # 5) B TCP ACK 前两段腾出窗口 -> 立即用 B 的序号/窗口补发
    st = call("POST", "/api/subflow/B/tcp-ack", {"ack_no": 6096})
    show("5) B 路 TCP ACK -> 6096（腾出窗口，B 立即补发，DSN 沿用）", st)
    rt = [s for s in st["subflows"]["B"]["segments"] if s["kind"] == "retrans"]
    assert [s["dsn_range"] for s in rt] == [[12192, 14240], [16288, 18336]]
    assert all(s["origin"] == "A" for s in rt)
    assert st["retrans_queue"] == []

    # 6) DATA_ACK 覆盖第一个补发段，但 B 尚未 TCP 确认 -> 不回收
    st = call("POST", "/api/data-ack", {"ack_dsn": 14240})
    show("6) DATA_ACK -> 14240（补发段未获 B 的 TCP ACK，不回收）", st)
    assert st["connection"]["reclaim_base"] == 12192

    # 7) B 一次性 TCP ACK 到 send_nxt，确认全部（含补发段）
    b_nxt = st["subflows"]["B"]["send_nxt"]
    st = call("POST", "/api/subflow/B/tcp-ack", {"ack_no": b_nxt})
    show("7) B 路 TCP ACK -> send_nxt（含两个补发段）", st)

    # 8) DATA_ACK 补齐 -> 两级齐备，缓存全部回收
    st = call("POST", "/api/data-ack",
              {"ack_dsn": st["connection"]["write_nxt"]})
    show("8) DATA_ACK 补齐 -> write_nxt（两级齐备，全部回收）", st)
    assert st["buffer"]["used"] == 0 and st["buffer"]["free"] == 32768

    print("\n所有断言通过 ✔")
    print(f"B 代发补发字节={st['subflows']['B']['retrans_sent']}，"
          f"A 累计 ACK={st['subflows']['A']['bytes_acked']}（断前冻结），"
          f"B 累计 ACK={st['subflows']['B']['bytes_acked']}")


if __name__ == "__main__":
    main()
