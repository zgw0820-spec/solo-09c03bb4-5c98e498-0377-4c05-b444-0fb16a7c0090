# 节点 OOM 诊断 API

单节点 OOM 事故的事后归属查询：输入内核 `oom-kill` 摘录和已退出容器的运行区间，
输出「被杀的是哪个容器实例」以及「触发限额的 cgroup 层级」。即使容器没有留下
OOM 记录，值班员还可以补录 cgroup v2 `memory.pressure` 的 `full` 累计计数，
按运行区间核算卡顿时段的内存阻塞占比上下界。FastAPI + SQLite，
用 Docker Compose 启动。

## 核心语义

| 项目 | 约定 |
| --- | --- |
| 时间 | 两类 OOM 记录都必须带 `boot_id`（节点启动 ID）；所有时刻都是**该次启动的单调时钟秒数**，不同启动之间不可比较 |
| PSI 时间单位 | memory.pressure 样本与评估窗口一律使用**单调时钟微秒**（`CLOCK_MONOTONIC`）：`sampled_monotonic_us` 是采样时刻，`full_total_us` 是采样瞬间 `memory.pressure` 中 `full total=` 的累计阻塞微秒 |
| OOM 记录去重 | `(boot_id, journal_cursor)` 唯一；整段 journal 重读是幂等的，返回 `duplicates` |
| 压力样本去重 | `(boot_id, cgroup_path, sampled_monotonic_us)` 唯一；同一采样时刻重复提交算 `duplicates`，已存读数不被覆盖 |
| 样本先于区间 | 样本只依赖 `boot_id` + cgroup 路径 + 单调时间，可以先录样本、后补运行区间；评估时才按区间 ID 关联 |
| 被杀实例 | 用 `task_memcg` + 事发时刻查运行区间：同 `boot_id`、同规范化 cgroup 路径、`start <= t < end` |
| 区间边界 | 半开区间 `[start, end)`：起点算命中，终点不算 |
| 触发层级 | 取 `oom_memcg`，路径规范化后作为 `triggering_level`；`null`/空/`/`/`global`/`node` 视为全局 OOM，记作 `"node"` |
| 缺实例记录 | 无区间覆盖时不猜测，`attribution_status = "pending_verification"`，`attribution_reason = "no_containing_interval"` |
| 迟到补录 | 诊断在查询时动态归属；补录区间/样本提交后，再查询即使用新证据，原始记录不被改写 |
| 路径复用 | 同一路径可被多个容器在不同时间段使用，按时间选择；跨 `boot_id` 的区间与样本永不比较。评估只取**本次运行区间 `[start,end)` 内**、同 `boot_id` 同规范化路径的样本，复用路径上一次/下一次实例的读数不会跨越区间边界参与计算 |
| 冲突退回 | 同 `boot_id`、同规范化路径的两个区间若重叠（`a.start < b.end && b.start < a.end`），**整批 409 退回**，不写入任何一条（含批内不冲突的记录） |
| 原结果保留 | 退回发生在 `BEGIN IMMEDIATE` 事务内，回滚后已提交数据不变；WAL 模式下补录期间读请求照常返回已提交结果 |
| 幂等重复 | 完全相同的区间重复提交算重复（`duplicates`），不算冲突 |
| 查询窗口 | `from` 含、`to` 不含；`status` 过滤只影响列表，`summary` 始终统计完整窗口 |
| 阻塞时长边界 | 相邻读数 `(t0,v0)→(t1,v1)` 的增量 `dv=v1-v0` 受 `0 ≤ dv ≤ dt` 约束。窗口只覆盖采样段一部分时，重叠部分的下界为 `max(0, dv-段外时长)`、上界为 `min(dv, 重叠时长)`，逐段求和 |
| 未知段 | 缺少采样覆盖（首条样本之前、末条样本之后）记 `uncovered`；累计计数倒退记 `counter_regressed`；增量大于经过时长记 `increment_exceeds_elapsed`。未知段贡献下界 0、上界整段时长 |
| 评估结论 | 下界占比达到门限 → `reached`（含等于）；上界占比低于门限 → `below`；门限落在上下界之间 → `insufficient_evidence` |
| 快照评估 | 单次评估在同一个 SQLite 连接快照内完成，查询期间并发补录不会在一次评估里混入两批证据；响应中的 `evidence_batch_high_watermark` 标明本次可见的最新证据批次 |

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
| POST | `/api/v1/memory-pressure/samples` | 补录 cgroup v2 `memory.pressure` 的 `full` 样本（微秒），可先于区间提交，按采样时刻去重 |
| POST | `/api/v1/memory-pressure/assessments` | 按运行区间 ID、区间内窗口（微秒）和占比门限评估阻塞占比上下界 |
| GET | `/api/v1/boots/{boot_id}/diagnoses?from=&to=[&status=]` | 按启动 ID 和时段查询诊断 |
| GET | `/api/v1/boots/{boot_id}/intervals` | 查看已生效区间（路径复用核对） |
| GET | `/api/v1/boots/{boot_id}/oom-kills` | 查看原始 OOM 记录（审计） |
| GET | `/api/v1/boots/{boot_id}/memory-pressure/samples` | 查看已提交的 PSI 样本（审计） |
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

### 示例 5：路径复用下的 memory.pressure 评估

`/p/reused` 先被 `ctr-old`、后被 `ctr-new` 使用。先只提交 `ctr-new` 运行期间
采到的 PSI 样本（此刻区间还没录，接口照样接受）；区间补录后，评估只会使用
落在 `ctr-new` 运行区间 `[100s, 102s)` 内的样本，`ctr-old` 时期同路径的读数
不参与：

```bash
# 1) 先录样本：100.0s/100.5s/101.0s 三个读数，full 累计 0 → 400ms → 450ms
curl -X POST localhost:8000/api/v1/memory-pressure/samples \
  -H 'content-type: application/json' --data-binary @examples/payloads/05_pressure_samples.json
# {"inserted":3,"duplicates":0,...}

# 2) 后补两个相邻区间，路径复用（第二条带重复斜杠和尾斜杠，规范化后同路径）
curl -X POST localhost:8000/api/v1/intervals -H 'content-type: application/json' -d '{
  "intervals":[
    {"boot_id":"b1","container_id":"ctr-old","cgroup_path":"/p/reused","start_monotonic":99,"end_monotonic":100},
    {"boot_id":"b1","container_id":"ctr-new","cgroup_path":"//p/reused/","start_monotonic":100,"end_monotonic":102}
  ]}'

# 3) 针对 ctr-new 的区间评估窗口 [100.0s, 101.0s)，门限 50%
curl -X POST localhost:8000/api/v1/memory-pressure/assessments \
  -H 'content-type: application/json' --data-binary @examples/payloads/06_pressure_assessment.json
# 窗口被完整采样覆盖：450ms / 1s = 0.45，上下界相等，0.45 < 0.5
# {"verdict":"below","stall_min_us":450000,"stall_max_us":450000,
#  "ratio_lower_bound":0.45,"ratio_upper_bound":0.45,
#  "unknown_elapsed_us":0,"unknown_segments":[], ...}

# 窗口只覆盖采样段的一部分 [100.25s, 100.75s) 时，按相邻读数给出上下界
curl -X POST localhost:8000/api/v1/memory-pressure/assessments -H 'content-type: application/json' -d '{
  "boot_id":"b1","interval_id":2,
  "from_monotonic_us":100250000,"to_monotonic_us":100750000,
  "threshold_ratio":0.5}'
# 第一段 dv=400ms/dt=500ms、重叠 250ms：下界 max(0,400k-250k)=150k，
# 上界 min(400k,250k)=250k；第二段再叠加 0..50k
# {"verdict":"insufficient_evidence",
#  "stall_min_us":150000,"stall_max_us":300000,
#  "ratio_lower_bound":0.3,"ratio_upper_bound":0.6, ...}
```

### 示例 6：迟到采样改变结论、异常计数按未知处理

先建区间、在没有样本时评估，只能得到证据不足；补录样本后再查，结论自动更新。
计数倒退或增量超过经过时长的采样段不会被猜测，按未知计入并给出原因：

```bash
# 区间 [100s, 102s)，此时一条样本都没有
curl -X POST localhost:8000/api/v1/memory-pressure/assessments -H 'content-type: application/json' -d '{
  "boot_id":"b1","interval_id":2,
  "from_monotonic_us":100000000,"to_monotonic_us":102000000,
  "threshold_ratio":0.1}'
# {"verdict":"insufficient_evidence","stall_min_us":0,
#  "stall_max_us":2000000,"unknown_segments":[{"reason":"uncovered",...}],
#  "samples_used":0,"evidence_batch_high_watermark":""}

# 迟到补录健康样本后重新评估：新查询立即使用新证据
curl -X POST localhost:8000/api/v1/memory-pressure/samples -H 'content-type: application/json' -d '{
  "samples":[
    {"boot_id":"b1","cgroup_path":"/p/reused","sampled_monotonic_us":100000000,"full_total_us":0},
    {"boot_id":"b1","cgroup_path":"/p/reused","sampled_monotonic_us":102000000,"full_total_us":300000}
  ]}'
curl -X POST localhost:8000/api/v1/memory-pressure/assessments -H 'content-type: application/json' -d '{
  "boot_id":"b1","interval_id":2,
  "from_monotonic_us":100000000,"to_monotonic_us":102000000,
  "threshold_ratio":0.1}'
# 300ms / 2s = 0.15 ≥ 0.1 → "reached"，high_watermark 变为新批次 ID

# 计数倒退：101.5s 的 full 累计反而小于前一条，该采样段整体未知
curl -X POST localhost:8000/api/v1/memory-pressure/samples -H 'content-type: application/json' -d '{
  "samples":[{"boot_id":"b1","cgroup_path":"/p/reused",
              "sampled_monotonic_us":101500000,"full_total_us":100}]}'
# 评估包含倒退段时：
# {"verdict":"insufficient_evidence",
#  "unknown_segments":[{"from_monotonic_us":101000000,
#                       "to_monotonic_us":101500000,
#                       "reason":"counter_regressed"}], ...}
# 增量大于经过时长（dv > dt）的原因码为 "increment_exceeds_elapsed"
```

## 实现说明

- `app/models.py` — 请求/响应模型与校验（cgroup 路径必须绝对路径并规范化；
  区间终点必须大于起点；PSI 时间与累计计数为非负整数微秒；评估窗口必须为
  正且落在运行区间内；门限取 `(0, 1]`）。
- `app/cgroups.py` — 路径规范化与 `oom_memcg` 分类（cgroup 层级 / `node`）。
- `app/db.py` — SQLite（WAL、`BEGIN IMMEDIATE` 单事务写入）、游标去重、
  重叠检测、按时刻归属；`memory_pressure_samples` 表保存 PSI `full` 累计
  读数，`assess_pressure()` 在单个连接快照内用相邻读数约束计算阻塞时长
  上下界、标注未知段并给出 `reached` / `below` / `insufficient_evidence`。
- `app/main.py` — 路由、409 错误体、422 校验、评估的 404（区间不存在或
  不属于该 `boot_id`）与 422（窗口越界）。
- `tests/test_api.py` — 31 项测试，覆盖去重、半开区间、路径复用、全局 OOM、
  补录更新、冲突整批退回、补录期间可读、并发读写。
- `tests/test_pressure.py` — 22 项测试，覆盖样本先于区间、去重与规范化、
  相邻读数上下界（整段/部分覆盖）、门限包含比较、无覆盖/计数倒退/增量越界
  三类未知段、本次运行隔离（路径复用与跨 boot）、迟到补录翻转结论、
  补录期间快照不串证据。

## 未完成 / 已知限制

- 本环境没有 Docker CLI，`docker compose up --build` 未实测；Dockerfile 与
  compose 文件按标准写法提供，Python 依赖版本与本地自测一致。
- SQLite 适合单节点、单写入者量级；多副本部署需换成 Postgres 或外部事务层。
- 未实现认证/鉴权与请求速率限制，按内网诊断服务假设。
- 只处理内存 cgroup v2 风格的路径，未解析 cgroup v1 的 controller 前缀语义；
  PSI 只采集 `memory.pressure` 的 `full total` 一行，未处理 `some` 与
  `cpu`/`io` 控制器。
- 未提供删除/纠正错误 OOM 记录与 PSI 样本的接口（原始事实只增不改；
  异常样本通过未知段原因码在评估结果中显式暴露）。
- 评估的微秒窗口由运行区间的秒级边界换算（`round` 到微秒）；若未来区间
  本身改为微秒存储，可消除这一层单位换算。
