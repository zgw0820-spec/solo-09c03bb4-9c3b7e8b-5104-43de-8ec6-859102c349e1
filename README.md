# MPTCP 双专线发送端演练（FastAPI）

网管核对“双专线传制品、断一路后哪些字节换路补发”的演练页。应用级模拟
MPTCP 发送端的两级确认与换路补发，**不是内核 MPTCP**，但完整呈现题目要求
的确认、窗口、回收与补发语义。

## 一、模型与两级确认

| 层级 | 确认 | 作用 |
|------|------|------|
| 子流级 | 各子流自己的 **TCP ACK**（累积，独立 TCP 序号空间） | 只释放**该子流自己**的发送窗口，推进 `snd_una` |
| 连接级 | **DATA_ACK**（累积，按数据序号 DSN） | 表示对端在 MPTCP 层收齐数据 |

**正文（payload）字节回收条件（两级都满足）**：
某 DSN 区间收到覆盖它的 DATA_ACK，并且**所有发过该字节、当前在线**的子流
都已在 TCP 层确认过，才能从 32 KiB 正文缓存中回收。只有 DATA_ACK、或只有
TCP ACK，都不会回收。

**断流补发**：断开某路时，把该路“已发送但尚未获 DATA_ACK”的 DSN 区间
交给另一路补发——

- 数据序号 **DSN 沿用原值**（对端按 DSN 去重/重组）；
- TCP 序号与发送窗口**用补发路自己的**；
- 补发复用原 payload 字节（引用计数，不复制数据），缓存余量不被额外占用；
- 补发路窗口不足时先进入补发队列，待其 TCP ACK 腾出窗口后自动发出。

## 二、目录结构

```
app/
  engine.py            # MPTCP 发送端模拟引擎（两级确认/窗口/补发/回收）
  main.py              # FastAPI 路由
  static/index.html    # 单页演练界面（原生 HTML/JS，无构建步骤）
tests/test_drill.py    # 6 个端到端测试（TestClient，含交错 ACK 断线补发）
scripts/demo_http.py   # 仅用标准库、对真实 HTTP 服务跑的演练脚本
Dockerfile
docker-compose.yml
requirements.txt
run.sh                 # 无 Docker 时的本地启动脚本
```

## 三、启动

### Docker Compose（推荐交付方式）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

### 本地直接运行（无 Docker 环境）

```bash
./run.sh                 # 自动建 .venv、装依赖、起 uvicorn
# 或手动：
python3 -m venv .venv
.venv/bin/python /tmp/get-pip.py    # 若系统 venv 缺 ensurepip
.venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 四、HTTP 接口

| 方法 | 路径 | 说明 |
|------|------|------|
| GET  | `/api/state` | 全量状态（缓存、两路窗口/区间/段表、事件流） |
| POST | `/api/write` | `{"size": 2048}` 分段写入制品，自动调度发送 |
| POST | `/api/subflow/{A|B}/disconnect` | 断开一路，在途未确认区间移交补发 |
| POST | `/api/subflow/{A|B}/reconnect` | 重连，新代次、新 TCP ISS、窗口重置 |
| POST | `/api/subflow/{A|B}/tcp-ack` | `{"ack_no": n}` 子流级累积 TCP ACK |
| POST | `/api/data-ack` | `{"ack_dsn": n}` 连接级累积 DATA_ACK |
| POST | `/api/reset` | 重置演练 |

## 五、页面展示内容

- 连接级：`write_nxt`、`DATA_ACK`、`reclaim_base`、缓存已用/余量（32 KiB）、
  待发区间、补发队列；
- 每路子流：在线状态/代次、累计 TCP ACK 字节、累计发送、代发补发字节、
  `snd_una`/`send_nxt`、窗口占用与余量、本路在途 DSN 区间、每段的
  DSN 区间 / TCP 序号区间 / 原始或补发标记 / 确认状态；
- 事件流：写入、发送、补发、TCP ACK、DATA_ACK、回收、断流、重连全程留痕。

## 六、测试

```bash
.venv/bin/python tests/test_drill.py          # 直接运行
.venv/bin/python -m pytest tests/ -q          # 或用 pytest
.venv/bin/python -I scripts/demo_http.py      # 对已启动服务跑 HTTP 演练
```

关键参数（`app/engine.py`）：正文缓存上限 `BUFFER_LIMIT=32 KiB`、
段大小 `DEFAULT_MSS=2048`、每路窗口 `DEFAULT_WIN=8 KiB`、初始 DSN `4000`、
A/B 两路 TCP 初始序号 `1000/2000`。
