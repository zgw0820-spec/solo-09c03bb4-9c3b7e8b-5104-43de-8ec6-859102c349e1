# MPTCP 双专线发送端演练（FastAPI）

网管核对“双专线传制品”的演练页，包含两个相互独立的模式：

1. **单制品模式**（`/`）：断一路后哪些字节换路补发；
2. **多制品分片复用模式**（`/mp`）：多件大小悬殊的制品共用一条 MPTCP
   连接，从空连接开始，应用层把未分配完的制品按片轮流映射到 DSN 区间，
   观察小制品能否穿插送达。

两者都是应用级模拟，**不是内核 MPTCP**，但完整呈现题目要求的确认、窗口、
回收、补发与分片复用语义。共用 Docker Compose 启动。

## 一、模型与两级确认

| 层级 | 确认 | 作用 |
|------|------|------|
| 子流级 | 各子流自己的 **TCP ACK**（累积，独立 TCP 序号空间） | 只释放**该子流自己**的发送窗口，推进 `snd_una` |
| 连接级 | **DATA_ACK**（累积，按数据序号 DSN） | 表示对端在 MPTCP 层收齐数据 |

**正文（payload）字节回收条件（两级都满足）**：
某 DSN 区间收到覆盖它的 DATA_ACK，并且**所有发过该字节、当前在线**的子流
都已在 TCP 层确认过，才能从 32 KiB 正文缓存中回收。只有 DATA_ACK、或只有
TCP ACK，都不会回收。两种模式共用这套 32 KiB 正文缓存与回收规则。

**断流补发（仅单制品模式）**：断开某路时，把该路“已发送但尚未获 DATA_ACK”
的 DSN 区间交给另一路补发——DSN 沿用原值、TCP 序号与窗口用补发路自己的、
补发复用原 payload 字节（引用计数），补发路窗口不足时先排队。

## 二、多制品分片复用模式

- **每轮从空连接开始**：`POST /api/mp/reset` 清空制品、缓存与两路序号，
  DSN 从 4000 起，A/B 两路始终在线。
- **随时登记制品**：只登记名称与总字节数（单件上限 16 MiB），可超过
  32 KiB；登记不预占缓存，缓存有余量时自动参与分配。
- **轮流取得 DSN 区间**：未分配完的制品按登记顺序轮转，每次拿一片新的
  DSN 区间，**每片最多一个 MSS（2048 B）**，同一制品内偏移严格递增，
  **已分配区间的归属固定**，之后只允许发送、不改换归属。
- **自动续发**：缓存或发送窗口一有余量就继续分配/发送；只有一件待发时，
  仍把它的连续分片分给 A、B 两路可用窗口（半满窗口也会被利用）。
- **TCP ACK 按段末提交**：`ack_no` 必须等于该路某个未确认段的 `tcp_end`，
  段内 ACK 一律 400 且状态不变；重复 ACK 不改变进度。
- **DATA_ACK 可落在段内**：只要 `data_ack_point <= ack_dsn <= sent_nxt`
  （连续已发 DSN 前沿）就接受；**越过连续已发 DSN 的确认整单拒绝且不改
  任何状态**；重复确认不增加进度。分配但尚未发出的字节不能确认。
- **段表**：每段标注制品名、制品内偏移、DSN 区间、TCP 序号区间与确认状态。
- **每件制品分别统计**：总字节、已分配、已发、已获 DATA_ACK、已分配未发、
  未分配与状态，页面按件显示进度条。

## 三、目录结构

```
app/
  engine.py            # 单制品引擎（两级确认/窗口/断流补发/回收）
  multipart.py         # 多制品分片复用引擎（轮转分配/自动续发）
  main.py              # FastAPI 路由（两套 API + 两个页面）
  static/index.html    # 单制品演练界面
  static/multipart.html# 多制品分片复用演练界面
tests/test_drill.py        # 7 个单制品端到端测试
tests/test_multipart.py    # 11 个多制品端到端测试
scripts/demo_http.py           # 单制品 HTTP 演练脚本（仅标准库）
scripts/demo_multipart_http.py # 多制品 HTTP 演练脚本（中途加入小件、交错确认）
Dockerfile
docker-compose.yml
requirements.txt
run.sh                 # 无 Docker 时的本地启动脚本
```

## 四、启动

### Docker Compose（推荐交付方式）

```bash
docker compose up --build
# 单制品演练：  http://localhost:8000/
# 多制品复用：  http://localhost:8000/mp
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

## 五、HTTP 接口

### 单制品模式

| 方法 | 路径 | 说明 |
|------|------|------|
| GET  | `/api/state` | 全量状态（缓存、两路窗口/区间/段表、事件流） |
| POST | `/api/write` | `{"size": 2048}` 分段写入制品，自动调度发送 |
| POST | `/api/subflow/{A\|B}/disconnect` | 断开一路，在途未确认区间移交补发 |
| POST | `/api/subflow/{A\|B}/reconnect` | 重连，新代次、新 TCP ISS、窗口重置 |
| POST | `/api/subflow/{A\|B}/tcp-ack` | `{"ack_no": n}` 子流级累积 TCP ACK |
| POST | `/api/data-ack` | `{"ack_dsn": n}` 连接级累积 DATA_ACK |
| POST | `/api/reset` | 重置演练 |

### 多制品分片复用模式

| 方法 | 路径 | 说明 |
|------|------|------|
| GET  | `/api/mp/state` | 制品进度、分配/待发队列、两路段表、缓存与事件流 |
| POST | `/api/mp/artifacts` | `{"name": "小件", "size": 2048}` 随时登记制品 |
| POST | `/api/mp/subflow/{A\|B}/tcp-ack` | `{"ack_no": n}` 段末 TCP ACK |
| POST | `/api/mp/data-ack` | `{"ack_dsn": n}` 可落在段内，越过已发前沿拒绝 |
| POST | `/api/mp/reset` | 新一轮：清空连接、缓存、制品与两路序号 |

## 六、页面展示内容

- 连接级：`alloc_nxt`（分配前沿）、`sent_nxt`（连续已发前沿）、`DATA_ACK`、
  `reclaim_base`、累计分配/发送/确认/回收字节、缓存已用/余量（32 KiB）；
- 制品表：每件的总字节、已分配、已发、已获 DATA_ACK、已分配未发、未分配、
  状态与进度条；
- 待发分片队列：制品、偏移、DSN 区间、字节数；
- 每路子流：在线状态、`snd_una`/`send_nxt`、窗口占用与余量、本路在途 DSN
  区间、段表（制品/偏移/DSN 区间/TCP 序号区间/确认状态）；
- 事件流：登记、分配、发送、TCP ACK、DATA_ACK、回收、重置全程留痕。

## 七、测试与演练

```bash
.venv/bin/python -m pytest tests/ -q                        # 全部 18 个测试
.venv/bin/python tests/test_multipart.py                    # 仅多制品
.venv/bin/python -I scripts/demo_multipart_http.py http://127.0.0.1:8000
.venv/bin/python -I scripts/demo_http.py http://127.0.0.1:8000
```

关键参数：正文缓存上限 `BUFFER_LIMIT=32 KiB`、段大小 `DEFAULT_MSS=2048`、
每路窗口 `DEFAULT_WIN=8 KiB`、初始 DSN `4000`、A/B 两路 TCP 初始序号
`1000/2000`。
