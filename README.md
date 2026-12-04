# CI 回环端口领用服务

并行集成测试场景下，CI 作业先向本服务**领用一个回环端口**写入客户端配置，
再通过本服务**启动测试 HTTP 进程**；服务只有在**从领用端口收到本次启动进程
本人的应答**后才向 CI 确认就绪。作业结束后端口被**归还**，归还在旧进程退出、
端口可重新绑定并被重新占住后才确认。

- 控制面：FastAPI（单进程 uvicorn，内存态端口池 + 作业状态机）
- 测试进程：`app/test_worker.py`，纯标准库 HTTP 服务，支持慢启动、故意启动
  失败、忽略 SIGTERM、SIGTERM 宽限等行为开关，并带一条可分块停住的样例 HTTP
  路由（见下文“演练：区分连不上与读到一半超时”）
- 部署：Docker Compose，默认一切绑定在容器内 `127.0.0.1` 回环地址

## 目录结构

```
app/
  config.py        环境变量配置（端口段、超时、轮询间隔、演练超时）
  port_pool.py     端口池：领用即真实占用，归还时重新绑定确认
  manager.py       作业状态机 + 子进程监督（轮询 /health、身份核对、回收）
                   + 按 job/instance 转发的演练控制
  http_client.py   标准库实现的最小 HTTP/1.1 客户端（GET/POST JSON）
  test_worker.py   可慢启动/可失败的测试 HTTP 进程（含 /drill/* 样例路由）
  main.py          FastAPI 路由
scripts/
  api-examples.sh  可执行的 API 请求走读（curl/jq）
tests/
  test_integration.py  端到端 HTTP 套件 + 进程内状态机/套接字语义套件
  test_drill.py        演练端到端套件（真实套接字：并发停顿/断连腾位/放行/旧实例）
Dockerfile
docker-compose.yml            默认部署（仅控制面发布到宿主回环）
docker-compose.hostports.yml  可选叠加：把测试端口也发布到宿主回环
```

## 快速开始（Docker Compose）

```bash
docker compose up -d --build
docker compose ps
# 在容器网络内执行可执行请求脚本（推荐，回环语义最纯粹）
docker compose exec allocator /srv/scripts/api-examples.sh
# 或从宿主直接调用控制面（控制面已发布到 127.0.0.1:8000）
curl -s http://127.0.0.1:8000/ports | jq
```

CI 客户端若运行在宿主上、需要直连测试端口，叠加发布端口的 compose 文件：

```bash
docker compose -f docker-compose.yml -f docker-compose.hostports.yml up -d --build
```

此时宿主可通过 `127.0.0.1:19000-19003` 访问容器内回环上的测试进程
（docker-proxy 转发；容器内部这些端口仍然只绑定在 `127.0.0.1`）。

### 本地无 Docker 运行

```bash
pip install -r requirements.txt
PORT_RANGE=19000-19003 BIND_HOST=127.0.0.1 \
  uvicorn app.main:app --host 127.0.0.1 --port 8000
BASE_URL=http://127.0.0.1:8000 ./scripts/api-examples.sh
python3 tests/test_integration.py            # 自启服务并跑全部测试
python3 tests/test_drill.py                  # 自启服务并跑演练测试
```

## 配置项（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PORT_RANGE` | `19000-19003` | 一小段可领用端口，支持 `a-b` 与逗号枚举 |
| `BIND_HOST` | `127.0.0.1` | 端口绑定地址，默认严格回环 |
| `POLL_INTERVAL` | `0.1` | 就绪轮询间隔（秒） |
| `HEALTH_TIMEOUT` | `1.0` | 单次 `/health` 连接/读取超时 |
| `STARTUP_TIMEOUT` | `30` | 启动就绪总超时，超时置 FAILED |
| `RELEASE_TIMEOUT` | `10` | 归还时等待端口可重新绑定的上限 |
| `RELEASE_SIGTERM_GRACE` | `1.5` | SIGTERM 后等多久升级 SIGKILL |
| `DRILL_TIMEOUT` | `5.0` | 控制面 → 测试进程的演练控制请求超时 |
| `DRILL_DRAIN_TIMEOUT` | `1.0` | 归还时结束演练后，等待停顿响应写完的上限 |

## API

| 方法/路径 | 作用 |
| --- | --- |
| `GET  /healthz` | 控制面存活 |
| `GET  /ports` | 端口池快照（free/leased） |
| `POST /jobs/allocate` | 领用一个空闲且被真实占住的端口，返回 `job_id`/`port` |
| `POST /jobs/{id}/start` | 在领用端口上启动测试进程，默认阻塞到 READY/FAILED |
| `GET  /jobs/{id}` | 查询作业状态 |
| `GET  /jobs/{id}/wait?states=READY,FAILED,RELEASED&timeout=30` | 长轮询等待状态 |
| `POST /jobs/{id}/release` | 停进程 → 等端口可重新绑定 → 重新占住 → RELEASED |
| `GET  /jobs` | 全部作业 |
| `POST /jobs/{id}/drill/open` | 为当前实例开启演练，设最多同时停住的响应条数 |
| `GET  /jobs/{id}/drill?instance_id=...` | 查询已发首段、仍在等待的响应数 |
| `POST /jobs/{id}/drill/release` | 结束演练，仍连着的客户端沿原连接收完正文 |

`/start` 请求体字段（全部可选）：

```json
{
  "startup_delay": 2.0,          // 慢启动：绑定前睡眠秒数
  "fail_before_listen": false,   // 故意在监听前以非零码退出
  "ignore_sigterm": false,       // 忽略 SIGTERM（验证 SIGKILL 升级）
  "sigterm_grace": 0.0,          // 收到 SIGTERM 后逗留秒数
  "no_reuseaddr": false,         // 测试进程监听 socket 不设 SO_REUSEADDR
  "wait": true,                  // false 时立即返回 STARTING，配合 /wait 使用
  "wait_timeout": 30.0
}
```

典型 CI 序列：

```bash
JOB=$(curl -s -X POST $BASE/jobs/allocate)
PORT=$(echo "$JOB" | jq -r .port); JID=$(echo "$JOB" | jq -r .job_id)
# 1. 先把端口写进客户端配置；此时客户端可以提前试连（会被快速拒绝/丢弃）
# 2. 启动测试服务，仅当本次进程在领用端口应答且身份匹配才返回 READY
curl -s -X POST $BASE/jobs/$JID/start -H 'Content-Type: application/json' \
  -d '{"startup_delay": 2.0}'
# 3. 跑测试 ...
# 4. 归还：进程退出且端口重新占住后才确认
curl -s -X POST $BASE/jobs/$JID/release
```

## 演练：区分“连不上”与“读到一半超时”

测试进程提供一条样例路由 `GET /drill/sample`。平时它直接返回完整正文；演练
开启后，它先发**响应头和第一段正文**，再停住等待 CI 放行：

- 开启：`POST /jobs/{id}/drill/open`，body
  `{"instance_id": "<start 返回的实例号>", "max_stalled": N}`。`N` 是**最多
  同时停住几条响应**。
- 查询：`GET /jobs/{id}/drill?instance_id=...` 返回
  `stalled`（已发首段、仍在等待的响应数）、`slots_in_use`、`completed`、
  `bypassed`（名额用满后被直接完整应答的条数）、`max_stalled`、`active`。
- 名额用满后：新的样例请求**仍直接返回完整正文**，不排队、不停顿；`/health`
  也照常应答（测试进程用 `ThreadingHTTPServer`，每条连接独立线程）。
- 客户端超时断开：停住的一侧轮询连接发现 EOF 后释放名额，名额可给下一条请求。
  注意“下一条”是指名额释放**之后**新发起的请求；名额仍满时发起的请求本来就会
  被直接完整应答。
- 放行：`POST /jobs/{id}/drill/release`，body `{"instance_id": "..."}`。演练
  立即结束；仍连着的客户端**沿原连接**收到剩余正文与结束块，新请求直接收齐。
- 归还作业时若演练仍在进行，控制面会先结束演练并短暂等待停住响应写完，再
  SIGTERM 回收进程，避免已放行的客户端被硬切断。

这样 CI 就能区分两种失败：连接被拒/拒绝（连不上，样例请求根本拿不到响应头）
与已经拿到首段、之后读超时（读到一半超时，客户端自己关闭连接）。

**按作业号与实例号**：所有 `/drill/*` 控制请求都必须带 `instance_id`，并且
控制面要求该作业当前状态为 READY、实例号与最近一次 `start` 生成的一致。作业
开始归还（RELEASING/RELEASED）或实例被重试替换后，针对旧实例的控制请求一律
返回 **409**；测试进程自身也按 `X-Job-Id`/`X-Instance-Id` 头复核身份，防止
控制请求误转发到回收复用端口上的新进程。

演练状态只存在于测试进程内且是内存态：作业归还/进程重启后随之消失。

`docker compose exec allocator /srv/scripts/api-examples.sh` 的第 7–15 步演示了
完整演练流程（curl 客户端、并发停顿、名额用满、健康检查、断连腾位、放行、旧
实例报错）。

## 关键设计与需求对应

1. **端口领到即实际占住**：服务启动时为端口段每个端口创建 `bind + listen`
   的持有者 socket；`allocate` 时才关闭该持有者并把端口交给作业，端口仍标记
   leased，其他作业拿不到。Linux 上两个监听 socket 即使都带 `SO_REUSEADDR`
   也不能同端口共存（已实测），占用保证不被削弱。
2. **启动失败后原端口重试**：FAILED 不回收端口，对同一 `job_id` 再次
   `start` 即在原端口启动新实例；每次启动生成新的 `instance_id`。
3. **客户端可提前试连**：ALLOCATED/STARTING 期间端口上没有监听者，连接被
   拒绝；端口空闲持有时由持有者接受并立刻丢弃，避免客户端挂死。
4. **就绪确认带身份核对**：监督协程轮询 `GET /health`，只有 HTTP 200 且响应体
   `job_id` 与 `instance_id` 同时匹配**本次 start 的实例**才置 READY；来自
   其他进程的应答一律忽略。
5. **慢启动不阻塞其他作业**：轮询在独立 asyncio 任务中进行，端口池与作业
   互不影响；一个作业慢启动时其他作业照常领用空闲端口（已并发实测）。
6. **归还受理后迟到应答无效**：`release` 第一步就把状态切到 RELEASING 并
   取消监督任务；所有 READY 写入都有状态守卫（仅 STARTING 且实例匹配才生效）。
   已实测：对 8 秒慢启动作业启动后立刻归还，9 秒后作业仍为 RELEASED。
7. **等旧进程退出、端口可重新绑定后才确认归还**：先 SIGTERM（宽限后
   SIGKILL 升级）回收进程组，再循环重新 `bind+listen` 探测；成功（新持有者
   重新占住端口）后才置 RELEASED。`SO_REUSEADDR` 让探测无需等待健康检查
   残留连接的 TIME_WAIT（约 60 秒），但仍会被存活监听者以 EADDRINUSE 拒绝。
8. **演练的两种失败可区分**：样例路由先发头与首段再停住，客户端因此能观察到
   “连不上/拿不到响应头”和“已拿到首段后读超时”两种不同失败；停住的响应由
   线程独立处理，不阻塞健康检查、额满时的完整应答或其他连接。

## 实测结果

`python3 tests/test_integration.py`（自启本地 uvicorn，标准库零第三方测试
依赖），当前 **43 项检查全部通过**，覆盖：

- 启动即全部端口真实占用；领用端口互异；池耗尽返回 503（10 并发领用 3 端口
  时恰为 3 成功 / 7 拒绝，端口互不重复）
- 提前试连被拒绝；慢启动作业不阻塞其他端口领用与就绪
- `/health` 应答的 job/instance/pid 身份核对；强制失败返回 502、保留同端口、
  重试成功且实例号更新
- 忽略 SIGTERM 的进程被 SIGKILL 回收；SIGTERM 宽限进程按宽限时长回收
- 归还后旧 HTTP 服务消失、端口被重新占住且可再次领用
- 慢启动期间归还，迟到应答无法翻回 READY；重复归还幂等；未知作业 404
- 进程内套接字语义：持有者存活时第二个监听者（同样带 SO_REUSEADDR）绑定失败

`python3 tests/test_drill.py` 当前 **28 项检查全部通过**（真实套接字），覆盖：

- 未开演练时样例路由直接返回完整正文
- 开演练（`max_stalled=2`）后两条响应各收到响应头 + 首段并停住；状态查询
  报 `stalled=2`/`slots_in_use=2`
- 第三条请求超出名额，立即收到完整正文；同一时刻 `/health` 正常应答
- 停住的客户端关闭连接后名额释放（`stalled` 2→1），下一条请求拿到该名额
  再次停住（2）
- 放行后两条原连接各自收完剩余正文与结束块（均在 3 秒内），状态回到
  `active=false`/`stalled=0`；放行后新请求直接收齐
- 错误/旧实例号的 open/status/release 一律 409；作业归还后旧实例控制请求
  409；强制失败 + 同端口重试后，用旧实例号控制 409、用新实例号正常
- 演练进行中直接归还作业：放行后停住的那条连接仍能收完正文

`scripts/api-examples.sh` 全流程走读通过（含慢启动、强制失败、同端口重试、
完整演练流程、归还后端口池复原）。

> 本开发环境未安装 Docker，容器路径通过 `Dockerfile` 与两份 compose 文件
> 静态校验（`docker compose config` 需在有 Docker 的环境执行）；服务本身与
> 全部测试已在本机 Python 3.11 实测通过。

## 待完成 / 已知限制
- 作业状态与端口占用为单进程内存态：uvicorn 必须单 worker 运行；服务重启
  后状态丢失（重启时会尽力回收仍存活的子进程）。多实例/持久化需要引入
  外部状态存储。
- 未内置鉴权，默认只监听宿主回环；跨网络暴露控制面前需自行加认证。
- 测试进程通过 `sys.executable -I app/test_worker.py` 拉起，要求容器内 Python
  可用（镜像已满足）；若要换成任意二进制服务，可在 `StartSpec` 中扩展命令模板。
- 测试进程通过 `sys.executable -I app/test_worker.py` 拉起，要求容器内 Python
  可用（镜像已满足）；若要换成任意二进制服务，可在 `StartSpec` 中扩展命令模板。
- 未提供 Prometheus 指标与结构化日志接入（当前为可读行日志）。
- 演练控制只针对测试进程的样例路由；真实业务服务的“停住”需要服务自身实现
  同样的名额/放行语义。停住中的响应没有独立的超时回收，完全依赖客户端断开
  或放行（CI 客户端需自带超时）。
- 本开发环境未安装 Docker：镜像/compose 只做了静态检查，Docker 路径（
  `docker compose config`、`up`、`exec`）需在有 Docker 的机器上执行一次。
