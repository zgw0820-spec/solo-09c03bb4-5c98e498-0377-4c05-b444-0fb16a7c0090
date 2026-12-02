# 节点 OOM 诊断 API

单节点 OOM 事故的事后归属查询：输入内核 `oom-kill` 摘录和已退出容器的运行区间，
输出「被杀的是哪个容器实例」以及「触发限额的 cgroup 层级」。FastAPI + SQLite，
用 Docker Compose 启动。

## 核心语义

| 项目 | 约定 |
| --- | --- |
| 时间 | 两类记录都必须带 `boot_id`（节点启动 ID）；所有时刻都是**该次启动的单调时钟秒数**，不同启动之间不可比较 |
| OOM 记录去重 | `(boot_id, journal_cursor)` 唯一；整段 journal 重读是幂等的，返回 `duplicates` |
| 被杀实例 | 用 `task_memcg` + 事发时刻查运行区间：同 `boot_id`、同规范化 cgroup 路径、`start <= t < end` |
| 区间边界 | 半开区间 `[start, end)`：起点算命中，终点不算 |
| 触发层级 | 取 `oom_memcg`，路径规范化后作为 `triggering_level`；`null`/空/`/`/`global`/`node` 视为全局 OOM，记作 `"node"` |
| 缺实例记录 | 无区间覆盖时不猜测，`attribution_status = "pending_verification"`，`attribution_reason = "no_containing_interval"` |
| 迟到补录 | 诊断在查询时动态归属；补录区间提交后，再查询即从待核对变为已归属，OOM 原始记录不被改写 |
| 路径复用 | 同一路径可被多个容器在不同时间段使用，按时间选择；跨 `boot_id` 的区间永不比较 |
| 冲突退回 | 同 `boot_id`、同规范化路径的两个区间若重叠（`a.start < b.end && b.start < a.end`），**整批 409 退回**，不写入任何一条（含批内不冲突的记录） |
| 原结果保留 | 退回发生在 `BEGIN IMMEDIATE` 事务内，回滚后已提交数据不变；WAL 模式下补录期间读请求照常返回已提交结果 |
| 幂等重复 | 完全相同的区间重复提交算重复（`duplicates`），不算冲突 |
| 查询窗口 | `from` 含、`to` 不含；`status` 过滤只影响列表，`summary` 始终统计完整窗口 |

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

数据存于命名卷 `oom-data`（容器内 `/data/oom.sqlite3`），容器重建不丢诊断历史。
本地开发：`pip install -r requirements.txt && uvicorn app.main:app --reload`，
可用 `OOM_DB_PATH` 覆盖数据库路径。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/oom-kills` | 提交一段 journal 摘录（OOM 记录，按游标去重） |
| POST | `/api/v1/intervals` | 提交已退出容器运行区间；有重叠则整批 409 |
| GET | `/api/v1/boots/{boot_id}/diagnoses?from=&to=[&status=]` | 按启动 ID 和时段查询诊断 |
| GET | `/api/v1/boots/{boot_id}/intervals` | 查看已生效区间（路径复用核对） |
| GET | `/api/v1/boots/{boot_id}/oom-kills` | 查看原始 OOM 记录（审计） |
| GET | `/healthz` | 健康检查 |

下面的示例使用仓库内的 `examples/payloads/*.json`，并对应一次真实的自测过程。

### 示例 1：路径复用

同一个 cgroup 路径先被 `ctr-old` 使用，之后被 `ctr-new` 复用；两条 OOM 记录
落在不同区间的同一路径上，按时间各自归属。相邻、跨启动的区间不算重叠：

```bash
curl -X POST localhost:8000/api/v1/intervals -H 'content-type: application/json' -d '{
  "intervals":[
    {"boot_id":"boot-1","container_id":"ctr-old","cgroup_path":"/p/reused","start_monotonic":100,"end_monotonic":200},
    {"boot_id":"boot-1","container_id":"ctr-new","cgroup_path":"//p/reused/","start_monotonic":200,"end_monotonic":300}
  ]}'
# 201 {"created": 2, ...}

curl -X POST localhost:8000/api/v1/oom-kills -H 'content-type: application/json' -d '{
  "entries":[
    {"boot_id":"boot-1","journal_cursor":"j1","event_monotonic":150,"task_memcg":"/p/reused","oom_memcg":"/p/reused"},
    {"boot_id":"boot-1","journal_cursor":"j2","event_monotonic":200,"task_memcg":"/p/reused","oom_memcg":"/p/reused"}
  ]}'

curl 'localhost:8000/api/v1/boots/boot-1/diagnoses?from=0&to=1000'
# j1 -> ctr-old（区间内），j2 -> ctr-new（恰好是第二个区间的起点，含起点）
# 若把 j2 的事件时刻改为 300，则返回 pending_verification（终点不含）
```

### 示例 2：迟到补录

先只有 OOM 记录，结果标为待核对；补录区间后再查，归属自动更新：

```bash
curl -X POST localhost:8000/api/v1/oom-kills -H 'content-type: application/json' -d '{
  "entries":[{"boot_id":"boot-late","journal_cursor":"L1","event_monotonic":500,"task_memcg":"/p/late","oom_memcg":null}]}'

curl 'localhost:8000/api/v1/boots/boot-late/diagnoses?from=0&to=1000'
# summary: {"pending_verification":1, "global_oom":1}
# diagnoses[0]: attribution_status="pending_verification",
#               attribution_reason="no_containing_interval",
#               triggering_level="node"   ← oom_memcg 为 null，全局 OOM

# 补录（路径带尾斜杠，规范化后匹配）
curl -X POST localhost:8000/api/v1/intervals -H 'content-type: application/json' -d '{
  "intervals":[{"boot_id":"boot-late","container_id":"ctr-late","cgroup_path":"/p/late/","start_monotonic":480,"end_monotonic":520}]}'

curl 'localhost:8000/api/v1/boots/boot-late/diagnoses?from=0&to=1000'
# 同一条 OOM：attribution_status="attributed", container.container_id="ctr-late"
# triggering_level 仍为 "node"（触发层级来自 oom_memcg，与归属无关）
```

### 示例 3：冲突整批退回

```bash
# 已有一条 [640, 815) 的区间
curl -X POST localhost:8000/api/v1/intervals -H 'content-type: application/json' \
  --data-binary @examples/payloads/04_intervals_conflict.json
# 409
# {"detail":"interval batch rejected: overlapping intervals",
#  "batch_id":"...","applied":false,
#  "conflicts":[{"boot_id":"...","cgroup_path":"...",
#    "incoming":{"container_id":"late-duplicate-run","start_monotonic":700.0,"end_monotonic":760.0},
#    "conflicts_with":{"stored_interval_id":1,"container_id":"3ab9f0c21d7e", ... }}]}

curl localhost:8000/api/v1/boots/<boot_id>/intervals
# 仍只有原来那一条：批内另一条不冲突的 "unrelated-clean-run" 也没有写入
# 将该条单独提交即可 201
```

### 示例 4：一遍完整流程（仓库自带数据）

```bash
curl -X POST localhost:8000/api/v1/oom-kills  -H 'content-type: application/json' --data-binary @examples/payloads/01_oom_kills.json
curl -X POST localhost:8000/api/v1/intervals  -H 'content-type: application/json' --data-binary @examples/payloads/02_intervals_partial.json
curl 'localhost:8000/api/v1/boots/b7f2c1a0-aa11-4c3d-9e2f-1234567890ab/diagnoses?from=0&to=2000'
# {"summary":{"total":2,"attributed":1,"pending_verification":1,"global_oom":1}, ...}
#   记录 1（812.417s）：attributed -> 3ab9f0c21d7e，triggering_level=pod-uid-7c1f.slice
#   记录 2（1904.006s）：pending_verification，triggering_level=node（全局 OOM）

curl -X POST localhost:8000/api/v1/intervals -H 'content-type: application/json' --data-binary @examples/payloads/03_intervals_backfill.json
curl 'localhost:8000/api/v1/boots/b7f2c1a0-aa11-4c3d-9e2f-1234567890ab/diagnoses?from=0&to=2000'
# summary 变为 {"attributed":2,"pending_verification":0}

# 重复提交同一段 journal：幂等
curl -X POST localhost:8000/api/v1/oom-kills -H 'content-type: application/json' --data-binary @examples/payloads/01_oom_kills.json
# {"inserted":0,"duplicates":2,"duplicated_cursors":[...]}
```

## 实现说明

- `app/models.py` — 请求/响应模型与校验（cgroup 路径必须绝对路径并规范化；
  区间终点必须大于起点）。
- `app/cgroups.py` — 路径规范化与 `oom_memcg` 分类（cgroup 层级 / `node`）。
- `app/db.py` — SQLite（WAL、`BEGIN IMMEDIATE` 单事务写入）、游标去重、
  重叠检测、按时刻归属。
- `app/main.py` — 路由、409 错误体、422 校验。
- `tests/test_api.py` — 31 项测试，覆盖去重、半开区间、路径复用、全局 OOM、
  补录更新、冲突整批退回、补录期间可读、并发读写。

## 未完成 / 已知限制

- 本环境没有 Docker CLI，`docker compose up --build` 未实测；Dockerfile 与
  compose 文件按标准写法提供，Python 依赖版本与本地自测一致。
- SQLite 适合单节点、单写入者量级；多副本部署需换成 Postgres 或外部事务层。
- 未实现认证/鉴权与请求速率限制，按内网诊断服务假设。
- 只处理内存 cgroup v2 风格的路径，未解析 cgroup v1 的 controller 前缀语义。
- 未提供删除/纠正错误 OOM 记录的接口（原始事实只增不改）。
