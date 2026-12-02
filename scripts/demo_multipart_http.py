#!/usr/bin/env python3
"""通过真实 HTTP 接口演练“多制品共用一条 MPTCP 连接”的分片复用。

场景：先登记 40 KiB 大件，在它传输中途加入 2 KiB 小件，观察小件是否
能穿插取得 DSN 区间并先完成；随后交错推进两路 TCP ACK（按段末）与
连接级 DATA_ACK（可落在段内），验证越界确认被拒绝、重复确认不推进。

用法：
  .venv/bin/python scripts/demo_multipart_http.py
  .venv/bin/python scripts/demo_multipart_http.py http://host:port

仅使用标准库，不依赖第三方包。
"""
from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
MSS = 2048
BUF = 32768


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
        return {"__error__": e.code, "detail": detail}


def must(method, path, body=None):
    out = call(method, path, body)
    if isinstance(out, dict) and "__error__" in out:
        raise SystemExit(f"[HTTP {out['__error__']}] {method} {path}: "
                         f"{out['detail']}")
    return out


def arts(st):
    return {a["name"]: a for a in st["artifacts"]}


def show(tag, st):
    c, b = st["connection"], st["buffer"]
    print(f"\n=== {tag} ===")
    print(f"  分配前沿={c['alloc_nxt']} 连续已发前沿={c['sent_nxt']} "
          f"DATA_ACK={c['data_ack']} 回收点={c['reclaim_base']}")
    print(f"  缓存 used={b['used']}/{b['limit']} free={b['free']} "
          f"待发片={len(st['pending'])}")
    for name, a in arts(st).items():
        print(f"  制品「{name}」{a['size']} B：已分配 {a['bytes_allocated']} "
              f"已发 {a['bytes_sent']} 已获DATA_ACK {a['bytes_data_acked']} "
              f"未分配 {a['remaining_unallocated']} [{a['status']}]")
    for name in ("A", "B"):
        f = st["subflows"][name]
        print(f"  子流 {name}: send_nxt={f['send_nxt']} snd_una={f['snd_una']} "
              f"窗口余量={f['window_available']} 在途DSN={f['unacked_dsn_ranges']}")


def main():
    must("POST", "/api/mp/reset")
    print(f"目标服务：{BASE}")

    # 1) 空连接登记 40 KiB 大件：只有一件待发，也应同时使用 A、B 两路
    st = must("POST", "/api/mp/artifacts", {"name": "大件", "size": 40 * 1024})
    show("1) 空连接登记 40 KiB 大件（超过 32 KiB 缓存）", st)
    A, B = st["subflows"]["A"], st["subflows"]["B"]
    assert A["bytes_sent"] == 8192 and B["bytes_sent"] == 8192, \
        "只有一件待发时也应利用两路窗口"
    big = arts(st)["大件"]
    assert big["bytes_allocated"] == BUF and big["remaining_unallocated"] == 8192
    assert all(a["dsn_range"][1] - a["dsn_range"][0] <= MSS
               for a in big["allocations"]), "每片最多一个 MSS"

    # 2) 传输中途加入 2 KiB 小件：缓存已满，先排队；一有回收立即穿插
    st = must("POST", "/api/mp/artifacts", {"name": "小件", "size": 2048})
    show("2) 中途登记 2 KiB 小件（缓存已满，等待回收腾位）", st)
    assert arts(st)["小件"]["allocations"] == []

    # 3) 交错确认：两路 TCP ACK 按段末，DATA_ACK 每次推进 4 KiB
    small_first_done = False
    for _ in range(30):
        st = must("GET", "/api/mp/state")
        for name in ("A", "B"):
            f = st["subflows"][name]
            if f["unacked_dsn_ranges"]:
                st = must("POST", f"/api/mp/subflow/{name}/tcp-ack",
                          {"ack_no": f["send_nxt"]})
        if st["connection"]["sent_nxt"] > st["connection"]["data_ack"]:
            target = min(st["connection"]["sent_nxt"],
                         st["connection"]["data_ack"] + 4096)
            st = must("POST", "/api/mp/data-ack", {"ack_dsn": target})
        cur = arts(st)
        if (cur["小件"]["bytes_data_acked"] == 2048
                and not small_first_done):
            small_first_done = True
            show("3) 小件先于大件获 DATA_ACK 完成（穿插送达）", st)
        if st["buffer"]["used"] == 0 and not st["pending"]:
            break
    st = must("GET", "/api/mp/state")
    show("4) 全部两级确认后缓存清空", st)
    assert small_first_done, "小件应在大件完成前穿插送达"
    assert arts(st)["小件"]["bytes_data_acked"] == 2048
    assert arts(st)["大件"]["bytes_data_acked"] == 40 * 1024
    assert st["buffer"]["used"] == 0

    # 4) 新一轮：校验段末 TCP ACK、越界/重复 DATA_ACK
    must("POST", "/api/mp/reset")
    st = must("POST", "/api/mp/artifacts", {"name": "校验件", "size": 4096})
    a = st["subflows"]["A"]
    seg_end = a["segments"][0]["tcp_range"][1]
    bad = call("POST", "/api/mp/subflow/A/tcp-ack", {"ack_no": seg_end - 1})
    print(f"\n段内 TCP ACK {seg_end - 1} -> HTTP {bad['__error__']}: "
          f"{bad['detail']}")
    assert bad["__error__"] == 400
    st = must("GET", "/api/mp/state")
    sent, alloc = st["connection"]["sent_nxt"], st["connection"]["alloc_nxt"]
    bad = call("POST", "/api/mp/data-ack", {"ack_dsn": sent + 1})
    print(f"越过已发前沿的 DATA_ACK {sent + 1} -> HTTP {bad['__error__']}: "
          f"{bad['detail']}")
    assert bad["__error__"] == 400
    now = must("GET", "/api/mp/state")
    assert now["connection"]["data_ack"] == st["connection"]["data_ack"]
    assert now["buffer"]["used"] == st["buffer"]["used"], "拒绝后状态必须不变"
    st = must("POST", "/api/mp/data-ack", {"ack_dsn": 4000 + 100})
    ev = st["connection"]["data_ack_events"]
    st = must("POST", "/api/mp/data-ack", {"ack_dsn": 4000 + 100})
    print(f"段内 DATA_ACK=4100 接受；重复提交后 "
          f"data_ack_events 仍为 {st['connection']['data_ack_events']}")
    assert st["connection"]["data_ack_events"] == ev
    show("5) 段内 DATA_ACK 与重复确认校验完成", st)

    print("\n所有断言通过 ✔")
    print(f"分配前沿={st['connection']['alloc_nxt']}（含未发字节），"
          f"连续已发前沿={st['connection']['sent_nxt']}")


if __name__ == "__main__":
    main()
