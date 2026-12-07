# 去重备份登记服务

FastAPI + SQLite 的备份登记与配额核算服务，面向「多个项目共用一块去重数据」的备份仓。

## 核算规则

- **块只存一份**：`blocks` 表以摘要为主键记录块长度；`refs` 表记录「备份 → 摘要」的引用。
- **按项目均摊**：一个块按其引用项目数等分，每个引用项目各付一份。
  - 同一项目内重复引用（同一清单内重复、或同一项目多个备份引用同一块）只算一个引用者。
  - 余数字节（`length % 引用项目数`）按**项目编号升序**依次多分 1 字节。
  - 每个块的各项目分摊之和严格等于块长度。
- **增量核算，不扫全仓**：除原始 `refs` 账本外，另有两张物化表：
  - `block_sharers(digest, project_id, share_bytes)`：每个块每个引用项目的当前分摊；
  - `project_usage(project_id, used_bytes)`：每个项目的当前用量，恒等于该项目各分摊之和。

  登记一份备份时只读取**清单自身的块**与该项目当前用量：

  - 项目已经引用过的块属于**未变化块**，直接复用物化分摊，对配额零增量；只增加其他项目的无关备份时，需要读取的引用数不随仓库增长。
  - 项目**首次引用**某块时，才把该块在「旧引用者 + 本项目」之间重新均摊，并按差额调整各项目用量。
- **配额核对使用登记后的用量**：新备份只对首次引用的块计费，预测总量超过配额则整份清单拒绝，事务回滚，不留任何部分登记。清单若只由项目已在引用的块组成，用量不变，即使项目已超额也照常登记。
- **并发**：所有写操作使用 `BEGIN IMMEDIATE`，配额检查与写入在同一事务内；SQLite 写锁 + `busy_timeout` 保证单进程多线程与多进程多 worker 下都按实际生效顺序串行核对，不会超额。被拒清单不写入任何数据，同号同清单重放走幂等分支、不做任何写操作，二者都不改变用量。
- **删除**：删除备份始终成功（不存在则 404），即使导致其他项目用量上升甚至超额。
  - 若该项目还有其他备份引用同一块，这块的所有分摊保持不变。
  - 仅当删掉的是该项目对该块的**最后一份引用**时，才在剩余引用者之间重新均摊（无剩余引用者则清掉该块的分摊行，块本身保留）。
  - 删除后立即按新份额核算；超额项目的剩余额度为负，其下一次登记按新份额判定，任何新增块继续被拒。

## 持久化与重启

- 核算格式版本记录在 `meta(accounting_version)`。
- 全新卷：首次写操作时随事务一次性建好物化数据，之后直接增量维护。
- 旧版本卷（无标记或版本较旧）：启动后首次访问时由原始 `refs` 重算**一次**并写入版本标记。
- 同卷重启：标记已存在且版本一致，**不重扫全仓**，直接复用卷上的物化表与用量。
- Docker Compose 把命名卷 `registry-data` 挂到容器 `/data`，重建容器不丢核算状态。

## 幂等与冲突

| 情况 | 结果 |
| --- | --- |
| 同一 `backup_id`，同一项目、同一清单（块顺序/长度一致） | `200`，返回原登记，`idempotent_replay=true`，不触碰用量 |
| 同一 `backup_id`，内容不同 | `409 BACKUP_CONFLICT` |
| 同一摘要已在仓中登记为别的长度（无论同号异号） | `409 DIGEST_LENGTH_CONFLICT` |
| 同一清单内同一摘要给出两个不同长度 | `409 DIGEST_LENGTH_CONFLICT` |
| 登记后预测用量超过配额 | `409 QUOTA_EXCEEDED`（整份清单不生效，用量不变） |

## 启动

```bash
docker compose up --build
# 服务监听 http://127.0.0.1:8000，数据卷 registry-data 挂在 /data
```

本地开发（无需 Docker）：

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```

## API 示例

```bash
# 建项目（配额单位：字节）
curl -s -X POST localhost:8000/projects \
  -H 'content-type: application/json' \
  -d '{"project_id":"p1","quota_bytes":1000}'

# 登记备份；同一清单内重复的块只算一份引用
curl -s -X POST localhost:8000/backups \
  -H 'content-type: application/json' \
  -d '{"backup_id":"b1","project_id":"p1",
       "blocks":[{"digest":"sha256:aa","length":100},{"digest":"sha256:aa","length":100}]}'

# 同号同清单重传 -> 200 + idempotent_replay=true
# 同号异内容    -> 409 BACKUP_CONFLICT
# 同摘要异长度  -> 409 DIGEST_LENGTH_CONFLICT
# 超配额        -> 409 QUOTA_EXCEEDED（整份清单不生效）

# 查询用量（含每块的分摊明细）
curl -s localhost:8000/projects/p1/usage

# 删除备份（总是成功；其他项目可能因此超额）
curl -s -X DELETE localhost:8000/backups/b1
```

一键演示（三个项目共用一个 100 字节块，先 34/33/33 分摊，删除 p3 后变 50/50）：

```bash
BASE_URL=http://127.0.0.1:8000 python3 examples/demo.py
```

并发配额校验（20 个请求抢 50 字节配额、每块 10 字节，应恰好 5 成功 15 拒绝）：

```bash
BASE_URL=http://127.0.0.1:8000 python3 examples/concurrency_check.py
```

增量核算校验（大仓小清单零增量、删除保留/重算分摊、超额后按新份额准入、幂等不写用量；14 项断言）：

```bash
BASE_URL=http://127.0.0.1:8000 python3 examples/incremental_check.py
```

## 测试

```bash
pip install -r requirements.txt -r requirements-dev.txt
pytest -q
```

- `tests/test_accounting.py` — 纯函数分摊性质（余数、和守恒、顺序无关）
- `tests/test_api.py` — 端到端：分摊、幂等、冲突、配额、删除、并发（14 个）
- `tests/test_incremental.py` — 增量读取不随仓库增长、同卷重启不重建、首引/末引才调份额、被拒与重传不改用量、删除超额后的准入、并发一致性（7 个）

## 结构

- `app/db.py` — SQLite 连接、事务（`BEGIN IMMEDIATE`）、WAL、全部建表语句（含物化表与 `meta`）
- `app/accounting.py` — 纯函数分摊（便于单测与全量重建时核对）
- `app/service.py` — 登记 / 删除 / 用量业务逻辑、物化表增量维护、版本化重建
- `app/schemas.py`、`app/main.py` — Pydantic 模型与路由
- `examples/` — 三个可对真实服务运行的 API 示例
