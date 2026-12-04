# collector-supervisor：共享依赖故障下的采集进程监管

用 FastAPI 监管三个本地 Python 子进程。`collector-a` / `collector-b` 组成
**shared 组**，共用同一个可模拟故障的依赖；`collector-c` 是独立服务。
依赖故障导致组内进程反复重启时，监管器会暂停该组的自动重启（冷却），
冷却后用"试启动"方式探测恢复，避免重启风暴拖慢恢复。

## 目录结构

```
├── docker-compose.yml          # 一键启动（dependency + supervisor）
├── supervisor/                 # 监管器（FastAPI）
│   ├── app/main.py             #   HTTP 接口
│   ├── app/supervisor.py       #   进程监管核心（状态机）
│   ├── requirements.txt
│   └── Dockerfile
├── dependency/                 # 共享依赖模拟服务（可切换健康/故障）
│   ├── app.py
│   ├── requirements.txt
│   └── Dockerfile
├── services/
│   └── collector.py            # 采集进程（三个实例共用，纯标准库）
└── scripts/
    ├── smoke_test.py           # 端到端冒烟测试（故障恢复 + 中途停用）
    ├── drill_test.py           # 演练功能端到端测试（扣探活/放行/到期/实例退出）
    └── drill_demo.sh           # 演练 API 手动演示（定向放行 + 原实例退出）
```

## 实现说明

### 角色

- **监管器**（`supervisor`，端口 8000）：asyncio  reconcile 循环（0.5s
  一拍）负责拉起/停止子进程、收割退出、推进组状态机；所有状态变更都
  在同一把异步锁内完成，接口请求与 reconcile 不会互相踩状态。
- **采集进程**（`services/collector.py`）：启动时初始化 ~1.5s，然后检查
  共享依赖，依赖不可用就"未就绪退出"（exit 1）；可用则携带本次启动的
  **就绪令牌**回调 `/internal/ready`。运行期每 2s 复查依赖，失联即退出
  （模拟依赖故障拖垮采集进程）。`collector-c` 不依赖共享依赖。
- **依赖模拟服务**（`dependency`，端口 9000）：`/health` 按开关返回
  200/503，`/admin/fail`、`/admin/recover` 拨动开关；内置演练管理器，
  可定向扣住某个采集实例的下一次探活。

### 演练（drill）：定向扣住单个采集进程的下一次探活

值班员复现"只有一个采集进程等不到共享依赖响应"的现场。用 `/status` 里
每个实例的**服务名 + 就绪令牌**（每次启动重新签发）选定一个**已就绪的
组内进程**，给定时限（TTL），扣住它**下一次真实探活**；其他实例的探活、
监管器自身的依赖检查一律直通。同一时间只允许一个活动轮次。

轮次状态机（本地编排 + 依赖侧单点拦截，两侧状态同名）：

```
  armed（已布防，等下一次探活）
    └─ 带目标令牌的下一次 /health 到达 → held（探活请求挂起）
          ├─ release mode=health → released：按依赖"当时"健康开关放行
          ├─ release mode=503    → force_503：本次探活只收到 503
          ├─ TTL 到期            → expired：到期仍扣住 → 按失败处理(503)
          └─ 监管器确认原实例退出 → instance_exited：中止等待(503)
```

- **先发生者为准**：放行、到期、原实例退出三条终结路径统一做"首态迁移"，
  已终结的轮次不再变化。重复或迟到的放行请求只回 `changed=false`，**不
  产生任何副作用，也影响不到后续探活**。
- **只扣下一次**：拦截按"服务名 + 本次启动令牌"匹配，且只处理轮次活动
  期间的第一个匹配请求；同组另一个进程、旧实例令牌、轮次终结后的探活
  全部直通。
- **原实例退出检测**：监管器每拍 reconcile 检查目标进程——进程消失、
  令牌变化（被新实例取代）或服务被停用，立即把轮次判为 `instance_exited`
  并通知依赖侧中止挂起的探活。
- **扣住期间仍可回收**：采集进程的探活用底层 socket + `select` 轮询，
  等待响应时每 0.25s 检查一次 stop/die 控制文件，所以探活被挂起期间
  停止/崩溃指令依然即时生效，不必等探活超时（实测 ~0.5s 回收）。
- **探活超时兜底**：采集进程探活超时 `DEP_PROBE_TIMEOUT_SECONDS`（默认
  45s）= 演练 TTL 上限 30s + 15s 余量，保证被扣探活在 TTL 内不会先因
  客户端超时而失败；布防 TTL 必须小于该值，否则接口 400。
- 演练只支持 shared 组内进程（独立服务 `collector-c` 会被 400 拒绝）。

演练 API（监管器 :8000）：

| 方法/路径 | 作用 |
|---|---|
| `POST /drills` | body `{"service","ttl_seconds"?}` 布防一轮；返回 `round_id` |
| `GET  /drills` | 轮次列表（活动轮次在前，含最近 20 轮历史） |
| `GET  /drills/{id}` | 按轮次查进度与结果（合并依赖侧实时状态） |
| `POST /drills/{id}/release` | body `{"mode":"health"\|"503"}` 放行/强制 503 |

依赖侧对应 `/admin/drills*`（由监管器内部调用，也可直接访问演示）。
`/status` 顶层新增 `drill` 字段展示活动轮次摘要。

### 组状态机（shared 组）

```
                 合计连续3次"未就绪就退出"
   normal  ───────────────────────────────►  cooldown
     ▲                                        │ 冷却到期（15s）
     │ 试启动服务真正就绪（令牌匹配）            ▼
     └──────────────────────────────────   trial（只试启动一个启用的服务）
       放行同组其他服务                         │ 试启动失败/超时/被停用
                    ◄─────────────────────────┘
                          重新冷却
```

- **计数**：组内两服务**合计**连续"未就绪就退出"达到 3 次（
  `FAIL_THRESHOLD`）即进入冷却，冷却期间全组停止、不再自动重启。
  已就绪进程之后的崩溃不计入；任何就绪事件清零计数。
- **试启动**：冷却到期后只拉起组内**一个启用的**服务。它真正上报就绪
  才放行同组其余服务；失败（退出/超时 20s）则重新冷却。
- **中途停用**：值班员在试启动途中停用该服务时，监管器立即作废本次
  就绪令牌、回收进程并重新冷却。**迟到的就绪信号**（旧令牌）会被
  `/internal/ready` 以 409 拒绝，不能放行同组。下次试启动自动改选
  另一个服务（`last_trial_service` 回避机制）。
- **就绪令牌**：每次启动签发新 UUID 令牌，随环境变量传给子进程；回调
  必须携带当前令牌才有效。进程退出或试启动被中止时令牌即作废。
- **独立服务**：`collector-c` 不参与组逻辑，崩溃后照常延迟 1s 重启，
  组冷却期间也不受影响。

### 停止/崩溃的双通道

正常环境用 SIGTERM（3s 宽限后 SIGKILL）停止子进程；同时为每个运行
实例写一份按令牌寻址的**控制文件**（`<name>.stop.<token>` /
`<name>.die.<token>`），子进程每 0.25s 轮询、发现即自行退出。这样在
信号受限的环境（seccomp 拦截 kill 的沙箱、容器内 UID 不一致）也能
可靠回收；`/services/{name}/kill` 的崩溃模拟同理（die 文件 → exit 1）。
令牌寻址保证旧文件不会影响下一次启动（启动前清理本服务旧文件）。

### 主要参数（环境变量）

| 变量 | 默认 | 说明 |
|---|---|---|
| `COOLDOWN_SECONDS` | 15 | 冷却时长 |
| `FAIL_THRESHOLD` | 3 | 触发冷却的合计连续未就绪退出次数 |
| `TRIAL_TIMEOUT_SECONDS` | 20 | 试启动就绪超时 |
| `RESTART_DELAY_SECONDS` | 1 | 重启退避 |
| `DEPENDENCY_URL` | `http://dependency:9000` | 共享依赖地址 |
| `DRILL_TTL_DEFAULT_SECONDS` | 15 | 演练默认扣住时限 |
| `DRILL_TTL_MAX_SECONDS` | 30 | 演练 TTL 上限（接口超过即 400） |
| `DEP_PROBE_TIMEOUT_SECONDS` | 45 | 采集进程单次探活超时（=TTL 上限 + 余量） |

## 快速开始

```bash
docker compose up --build
```

- 监管器 API：http://localhost:8000 （交互文档 `/docs`）
- 子进程日志：容器内 `/app/logs/<服务名>.log`（已挂载到 `./logs`）

无 Docker 的本地跑法（需 Python≥3.11 与 fastapi/uvicorn/httpx）：

```bash
cd dependency && uvicorn app:app --port 9000 &
cd supervisor && DEPENDENCY_URL=http://127.0.0.1:9000 \
  SUPERVISOR_SELF_URL=http://127.0.0.1:8000 \
  COLLECTOR_PATH=$PWD/../services/collector.py LOG_DIR=/tmp/suplogs \
  uvicorn app.main:app --port 8000 &
```

## API 示例

```bash
# 总览：进程状态 + 冷却/试启动情况 + 依赖健康
curl -s localhost:8000/status | jq

# 模拟共享依赖故障 / 恢复
curl -s -X POST localhost:8000/dependency/fail
curl -s -X POST localhost:8000/dependency/recover

# 值班员停用 / 启用某个服务
curl -s -X POST localhost:8000/services/collector-b/disable
curl -s -X POST localhost:8000/services/collector-b/enable

# 模拟进程崩溃（测试辅助）
curl -s -X POST localhost:8000/services/collector-c/kill

# ---- 演练：定向扣住 collector-a 的下一次探活 ----
# 1) 从 /status 取已就绪实例的服务名与令牌（实例标识）
curl -s localhost:8000/status | jq '.services["collector-a"] | {ready, token, pid}'

# 2) 布防一轮（TTL 20s；省略 ttl_seconds 用默认 15s）
RID=$(curl -s -X POST localhost:8000/drills -H 'Content-Type: application/json' \
  -d '{"service":"collector-a","ttl_seconds":20}' | jq -r .round_id)

# 3) 轮询到 held（这次探活已被扣住）；其他实例探活照常
curl -s localhost:8000/drills/$RID | jq .

# 4a) 按依赖当时健康状态放行（健康则该探活得 200，进程不退出）
curl -s -X POST localhost:8000/drills/$RID/release \
  -H 'Content-Type: application/json' -d '{"mode":"health"}'
# 4b) 或者只让这次探活收到 503（采集进程判定依赖失联而退出，监管器自动重启）
curl -s -X POST localhost:8000/drills/$RID/release \
  -H 'Content-Type: application/json' -d '{"mode":"503"}'

# 5) 轮次列表 / 单轮查询；重复或迟到的放行只回 changed=false
curl -s localhost:8000/drills | jq .
```

完整手动演示（定向放行 + 原实例退出两个场景）：

```bash
bash scripts/drill_demo.sh
```

冷却期间 `/status` 节选（实测）：

```json
"group": {
  "mode": "cooldown",
  "consecutive_not_ready_exits": 3,
  "cooldown": {"active": true, "remaining_seconds": 14.6, "reason": "threshold-reached"},
  "trial": {"active": false, "service": null}
},
"services": {
  "collector-a": {"running": false, "ready": false, "last_exit_code": 1},
  "collector-b": {"running": false, "ready": false, "last_exit_code": 1},
  "collector-c": {"running": true,  "ready": true}
}
```

试启动期间：

```json
"trial": {"active": true, "service": "collector-b", "elapsed_seconds": 1}
```

恢复后：`"group": {"mode": "normal", "note": "released by collector-b"}`。

## 实测结果

本仓库在交付前做了两轮端到端实测（`scripts/smoke_test.py`，直接驱动
监管器 API 断言状态机）。第一轮发现并修复了一个真实缺陷：试启动途中
停用时，令牌先于停止指令被作废，导致按令牌寻址的停止文件写不出去，
进程只能靠自身依赖检查超时退出（信号受限环境下回收延迟 ~5s）。修复
后（先送达回收指令再作废令牌）重测，**17 项断言全部通过，总耗时 72s**：

```
[  0.2s] 依赖故障注入
[ 16.3s] 组进入冷却：合计未就绪退出=3，组内两服务停止
[ 19.4s] 冷却期间组内零新增启动（自动重启确实暂停）
[ 22.0s] 独立服务 collector-c 被 kill 后照常重启（不受组冷却影响）
[ 31.6s] 冷却到期 → 试启动 collector-a
[ 37.1s] 依赖仍故障 → 试启动失败 → 重新冷却（原因 trial-exit）
[ 52.7s] 第二次试启动 collector-b → 立即停用 → trial_aborted=true
[ 53.1s] 0.4s 内回收完毕，组回到冷却
[ 53.1s] 用旧令牌补发"迟到就绪" → 409 拒绝，同组未被放行
[ 68.7s] 第三次试启动自动改选 collector-a（未选已停用的 b）
[ 70.1s] 恢复依赖 → 试启动就绪 → 组放行，故障计数清零
[ 71.9s] 重新启用 collector-b → 拉起就绪；终态三进程全部 ready
```

监管器日志佐证（中途停用 + 迟到就绪）：

```
shared group -> cooldown (trial-aborted:collector-b-disabled) for 15.0s
stopping collector-b (state-change)
[collector-b] control: STOP -> graceful exit
STALE ready from collector-b ignored        # 旧令牌就绪被拒
```

> 注：本交付环境无 Docker 守护进程，运行验证在本地以相同拓扑
> （dependency + supervisor + 3 个子进程）完成；compose 配置经 YAML
> 校验，Dockerfile 未实际构建。另外本环境 seccomp 拦截 kill 系统调用，
> 恰好实测了"信号受限 → 控制文件兜底"的回收路径。

### 演练功能实测（本次新增）

在上述本地拓扑上跑了三层验证，全部通过：

1. **依赖侧演练管理器单元测试**（`/tmp` 隔离脚本，18 项）：armed/held
   迁移、非目标直通、单轮冲突、health/503 放行、armed 与 held 两种 TTL
   到期、abort、重复/迟到操作幂等、历史淘汰。
2. **演练端到端**（`scripts/drill_test.py`，**31s 全部断言通过**）：
   - health 放行后原实例令牌不变（探活拿到 200，进程不退出）；
   - 503 放行后原实例退出、新实例重启就绪，组回 normal；
   - 活动轮次期间再布防 409；独立服务 400、未知服务 404；
   - TTL 到期 → expired，原实例退出重启；迟到放行 `changed=false`；
   - held 后 kill 原实例 → 监管器确认 `instance_exited`，新实例不受影响；
   - 轮次列表/未知轮次 404、终态三进程就绪。
3. **专项手动实测**：
   - **隔离性**：collector-a 被扣住期间，同组 collector-b 连续 4 次真实
     探活全部 200，旧令牌探活也直通；
   - **按当时健康状态**：held 后先把依赖切故障再 health 放行，被扣探活
     实际收到 503（采集日志 `probe -> HTTP 503`）、原实例退出；
   - **扣住期间可回收**：held 中写 stop 控制文件，**0.5s 内**进程退出，
     无需等 45s 探活超时；
   - **并发约束**：8 个并发布防只有 1 个 201，其余 7 个 409。

实现过程中发现并修复了两个真实缺陷：① 采集进程手写 HTTP 请求时
`putrequest` 已自动补 Host 又重复添加，重复 Host 头被依赖端判为非法
请求（探活全 400，组误进冷却）；② 演练编排器锁属性名不一致导致
reconcile 报错。另修复一个布防并发窗口（本地置 active 与依赖侧确认
之间加 `arming` 标记，避免并发 start 穿过 409）。

## 余项 / 限制

- 冷却时长固定，未做指数退避；冷却/试启动历史只保留最近一次原因。
- 状态全在内存，监管器重启后重新计数；未接外部监控指标（可再加
  Prometheus 端点）。
- 就绪为一次性上报，无运行期心跳/健康检查（进程退出靠 reap 发现）。
- 就绪令牌出现在 `/status` 输出中（便于演示"迟到就绪"），生产应隐藏；
  接口未做认证鉴权，仅适合内网/演示。
- 三个服务定义目前硬编码在 `supervisor.py`，可改为配置文件声明。
- 演练轮次历史只在内存保留最近 20 轮；监管器或依赖服务重启后演练状态
  丢失（重启时监管器会向依赖侧 abort 未决轮次，但不跨重启持久化）。
- 演练依赖采集进程在探活请求头携带令牌标识；若监管器与依赖之间还有
  会剥离自定义头的代理，需放行 `X-Drill-*` 头。
- Docker 镜像与 compose 未在本环境实际构建（无 Docker 守护进程），
  仅做了 YAML 校验、构建上下文核对与容器式导入验证。
