# 运单扫描维护 · 对账报表共享读事务与 WAL 截断

Flask + SQLite（WAL）演示/运维小工具：值班员维护运单扫描记录，同时观察“打开的报表用长读事务占住 WAL，导致 `PRAGMA wal_checkpoint(TRUNCATE)` 受阻”的完整过程。报表读连接全局上限两条，同数据版本的报表共用一条读事务。

## 功能

- **维护页 `/`**
  - 实时显示 `journal_mode`、WAL 文件大小、主库大小、扫描记录数、占用 WAL 的报表数，以及**实际占用的报表读连接数（x / 2）与每条连接的版本、共享报表数**。
  - “立即尝试截断”按钮执行 `PRAGMA wal_checkpoint(TRUNCATE)`，原样展示 SQLite 返回的 `(busy, log, checkpointed)`、WAL 前/后字节数与耗时。
  - 打开/解除/关闭报表，查看当前所有报表状态（含数据版本、读连接编号、是否共享）。
  - 补录扫描（独立写连接）与更正扫描（版本 +1，写入审计表）；列表下方可直接点行载入更正表单。
- **报表页 `/reports/<token>`**
  - 打开时接入读连接池并记录快照；同数据版本的报表共用同一条长读事务，分页报表各自独立排序、翻页和计时。
  - 每次翻页展示“第 x / y 页”，页内行序与内容以打开报表时为准。
  - “解除报表对 WAL 的占用”按钮：本报表退出共享读事务（连接仅在最后一份报表退出时才回滚关闭），随即尝试截断并显示结果；解除后仍按打开时的内存快照翻页。可勾选“模拟解除途中失败”，失败后报表、快照与当前页不变，WAL 仍被占用，可重试。
  - “关闭报表”丢弃快照并退出共享读事务；重新打开报表即可看到期间已提交的补录/更正。
- **API**（均可直接用 curl 驱动，见下）：
  - `GET /api/health`、`GET /api/state`（含 `reader_connections_used`、`reader_connections_max`、`reader_pool`）
  - `POST /api/checkpoint`
  - `POST /api/scans`、`POST /api/scans/<id>`
  - `POST /api/reports`、`GET /api/reports`、`GET /api/reports/<token>`
  - `GET /api/reports/<token>/pages/<n>`、`POST /api/reports/<token>/next|prev`
  - `POST /api/reports/<token>/release`（`{"simulate_failure": true, "delay_ms": 300}`）、`POST /api/reports/<token>/close`

## 设计要点

- **读连接全局上限两条（`ReaderPool`）**：进程最多持有两条报表读 SQLite 连接，每条连接保持一条延迟读事务。每次补录/更正在同一写事务内把 `app_meta.data_version` 加一；报表通过自己的读事务读到该版本，因此**两次写入之间打开的报表数据版本相同、共用一条连接/读事务**，各自仍独立排序、翻页、计时并持有独立内存快照。
- **满额规则**：两条连接都被其他版本占用时，打开新版本报表返回 409“读连接已满”，且失败不占名额；若当前版本已有连接，即使两条都在用，同版本报表仍继续接入、永不需要第三条连接。关闭、解除或超时只让这一份报表退出共享事务，**最后一份退出时才回滚并关闭连接**。
- **WAL 占用是真实的长读事务**：共享连接执行 `BEGIN` 后保持不提交；在 WAL 模式下这个读事务会阻止 `wal_checkpoint(TRUNCATE)`，SQLite 返回 `busy=1`。
- **快照一致性有两层**：报表打开时把有序结果集读入内存作为兜底快照；报表未解除时每页都通过共享读事务查询（`served_from=wal-read-transaction`），解除后同一快照从内存分页（`served_from=memory-snapshot`），因此解除前后行序和内容完全一致。
- **写入无需等报表读完整表**：写操作走独立的 keeper 写连接并由写锁串行；报表读连接不参与写锁，WAL 下读写互不阻塞。
- **`wal_autocheckpoint=0`**：关闭自动检查点，WAL 的增长和截断结果才可复现。因此刚打开报表、WAL 还是 0 字节时不会受阻；补录/更正产生新帧后，报表下一页读取会钉住这些帧，随后的截断即返回 busy。
- **截断使用 300ms busy_timeout**：受阻时值班员约 0.3 秒内看到 `busy=1`，而不是卡住数秒。
- **报表注册表与连接池在进程内存**：所以容器以单 worker + 多线程（gunicorn gthread）运行；空闲超时（默认 30 分钟）自动关闭并释放读连接，最多同时打开 8 份报表（报表数量上限），读连接上限独立固定为两条。

## 用 Docker Compose 启动

```bash
docker compose up --build -d
# 打开 http://localhost:8000/
```

数据持久化在命名卷 `waybill-data`，首次启动自动建表并写入 23 条演示扫描记录。

常用环境变量（compose 已透传，可在 `.env` 中覆盖）：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `APP_PORT` | `8000` | 宿主机端口 |
| `WAYBILL_DB_PATH` | `/app/data/waybills.db` | 数据库路径 |
| `REPORT_TTL_SECONDS` | `1800` | 报表空闲自动关闭时间，`0` 表示不超时 |
| `MAX_OPEN_REPORTS` | `8` | 同时打开的报表数量上限 |
| `MAX_READER_CONNECTIONS` | `2` | 报表读连接（长读事务）上限，同版本报表共用一条 |
| `DEFAULT_PAGE_SIZE` | `5` | 默认每页行数（1-50） |
| `SWEEP_INTERVAL_SECONDS` | `5` | 超时清理线程间隔，`0` 关闭 |
| `SEED_DEMO_DATA` | `true` | 空库时写入演示数据 |

停止 / 清空数据：

```bash
docker compose down          # 保留数据卷
docker compose down -v       # 连同数据卷一起删除
```

## 本地开发 / 测试

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
pytest -q
# 不进容器直接跑：
WAYBILL_DB_PATH=$PWD/data/waybills.db gunicorn --workers 1 --worker-class gthread --threads 8 wsgi:app
```

## curl 复现一遍

```bash
B=http://localhost:8000

# 两条读连接、同版共享、满额拒绝的完整过程
curl -s $B/api/state | jq '{used: .reader_connections_used, max: .reader_connections_max}'
T1=$(curl -s -X POST $B/api/reports -d '{"page_size":5}' | jq -r .token)   # 占用连接 #1
T2=$(curl -s -X POST $B/api/reports -d '{"order":"oldest"}' | jq -r .token) # 同版本，复用连接 #1
curl -s -X POST $B/api/scans -d '{"waybill_no":"YD20261201001","scan_type":"揽收","location":"上海","scanned_at":"2026-12-01 08:00:00","note":"补录"}' >/dev/null
T3=$(curl -s -X POST $B/api/reports -d '{}' | jq -r .token)               # 新版本，占用连接 #2（满额）
curl -s -X POST $B/api/scans -d '{"waybill_no":"YD20261201002","scan_type":"到件","location":"南京","scanned_at":"2026-12-01 09:00:00","note":"补录"}' >/dev/null
curl -s -X POST $B/api/reports -d '{}'                                     # 409 读连接已满
curl -s -X POST $B/api/reports/$T3/close >/dev/null                        # 最后一份退出，释放连接 #2
curl -s -X POST $B/api/reports -d '{}' | jq '.report.data_version'         # 重新接入当前版本

TOK=$T1
curl -s -X POST $B/api/checkpoint | jq '.checkpoint'          # busy=1
curl -s $B/api/reports/$TOK/pages/2 | jq '.page.rows[].id'    # 仍是快照
curl -s -X POST $B/api/reports/$TOK/release -H 'Content-Type: application/json' \
  -d '{"simulate_failure":true,"delay_ms":300}' | jq '{ok,reason}'
curl -s -X POST $B/api/reports/$TOK/release -H 'Content-Type: application/json' \
  -d '{}' | jq '.checkpoint'                                  # busy=0, after_bytes=0
curl -s $B/api/reports/$TOK/pages/3 | jq '.page.rows[].id'    # 快照行序不变
curl -s -X POST $B/api/reports/$TOK/close | jq '.report.status'
```
