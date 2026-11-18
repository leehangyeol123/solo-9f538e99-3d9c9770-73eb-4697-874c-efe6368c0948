# 告警值班控制台（FastAPI + SQLite + Docker Compose）

值班工程师维护服务时暂停新故障通知，同时保证通知端不会留下"已恢复但没通知"的故障。
系统由两个容器组成：

| 服务 | 端口 | 职责 |
| --- | --- | --- |
| `alert-app` | 8000 | 告警控制台：事件接入、静默管理、告警/通知状态查询、发件箱 worker |
| `notifier` | 8001 | 本地通知端：接收通知、模拟丢回执、按通知号去重、展示最终状态 |

## 快速启动

```bash
docker compose up --build
# 控制台:   http://localhost:8000/
# 通知端:   http://localhost:8001/
```

`LOSE_FIRST_N=1` 表示每个**新通知号**的首次投递返回 HTTP 500（回执丢失，消息已落库），
应用随后用**同一个通知号**重试，通知端去重后返回成功。设为 0 可关闭模拟。

无 Docker/PyPI 的环境可用标准库 runner 启动（业务逻辑与 FastAPI 版本完全共用 `common/`）：

```bash
ALERT_PORT=8000 NOTIFIER_PORT=8001 \
NOTIFIER_URL=http://127.0.0.1:8001 \
ALERT_DB_PATH=./data/alerts.db NOTIFIER_DB_PATH=./data/notifier.db \
python3 -I runner/__main__.py
```

多 worker（共享同一发件箱）可用 `ROLE=alert` 另起进程，指向同一个 `ALERT_DB_PATH`：

```bash
ROLE=alert ALERT_PORT=8010 ALERT_DB_PATH=./data/alerts.db \
NOTIFIER_URL=http://127.0.0.1:8001 python3 -I runner/__main__.py
```

## 事件接入 API

`POST /api/events`

```json
{ "fingerprint": "hostA/disk", "seq": 1, "kind": "firing", "summary": "disk 92%" }
```

- `kind`：`firing`（触发）或 `recovery`（恢复）
- `(fingerprint, seq)` 唯一；`seq` 在同指纹内严格递增

### 幂等与顺序规则

| 场景 | 行为 |
| --- | --- |
| 同指纹同序同文重试 | 返回 `duplicate_replayed`，沿用原结果，不产生新通知 |
| 同指纹同序异文 | HTTP 409 `conflicting_event`，拒绝 |
| 旧序号（`seq <= current_seq`） | HTTP 409 `stale_event`，当前状态不被改写 |
| 无告警时的恢复 | HTTP 409 `stale_event` |
| 恢复后再次触发 | 轮次（round）+1，视为新一轮，重新走触发/恢复通知 |

## 静默规则

- `POST /api/silence`，body：`{"duration_seconds": 60, "reason": "维护"}`
  （也支持绝对时间 `until_ts`）；`DELETE /api/silence` 立即解除；`GET /api/silence` 查询。
- 静默期内的新触发**只更新告警**（序号/摘要），不产生通知。
- **此前已通知故障的恢复不受静默影响**，恢复通知照常入发件箱。
- 静默到期（或手动解除）后，worker 只补发**仍在触发且本轮从未通知**的故障；
  静默期内已经恢复的轮次保持静默，不会补发。

## 通知投递与去重

- 通知号格式：`{fingerprint}#r{round}:{kind}`，同一轮的 firing/recovery 各一个稳定号码，
  重试永远复用该号码。
- 发件箱表（`notifications`）状态机：`pending → in_transit → delivered`，
  失败按 `attempts` 退避重试（1s 起，上限 30s）。
- **同指纹严格按状态顺序送达**：只允许每个指纹的队首（最早未送达的一条）参与投递；
  前一条未 delivered（包括退避等待、正在重试、回执丢失）时，后一条不会被发出。
  因此触发不会被恢复越过，恢复也不会被下一轮触发越过。
- **不同指纹互不阻塞**：队首阻塞只隐藏本指纹后续行；其他指纹的到期通知在同一轮
  调度里继续投递，A 的重试不会拖住 B。
- **投递租约**：每条 `in_transit` 行带有 `lease_owner / lease_token /
  lease_expires_at`，同一时刻只有一个 worker 能认领。租约到期（发送超时、
  worker 停止未及上报、进程被强杀）后，任意 worker 可用**原通知号**重新认领重试。
  优雅停止（SIGTERM/worker.stop）会立即交还租约，不必等超时。
- **结果栅栏**：回写结果时必须同时匹配 `status='in_transit'`、当前 `lease_token`
  与 `lease_owner`。租约过期后被他人重新认领的迟到成功/失败结果会被丢弃，
  不会覆盖更新的结果，也不会把已送达的行重新打开。
- 通知端以通知号为主键去重：首次见到的号码落库；同号重试返回 `duplicate: true`，
  只累加 `attempts_seen`；同号异文返回 409。租约超时导致的两次在途投递由通知端
  按号收敛为一条。
- 两个 SQLite 库都挂载在 Docker volume，重启后发件箱继续投递、通知端记录保留，
  不漏发、不重复；迟到的旧序号事件无法覆盖恢复后的状态。
- 多个告警实例可共享同一个 `ALERT_DB_PATH`（SQLite WAL + `BEGIN IMMEDIATE`
  串行化写事务）同时跑 worker；启动迁移会把旧库补上租约列，并把上次进程遗留的
  `in_transit` 行放回可重试队列。

## 其他 API

| 方法/路径 | 说明 |
| --- | --- |
| `GET /api/alerts` | 告警列表（含当前轮 firing/recovery 通知状态）+ 当前静默状态 |
| `GET /api/alerts/{fingerprint}/events` | 单指纹事件历史 |
| `GET /api/notifications` | 发件箱明细（状态、尝试次数、错误、入队/送达时间） |
| `GET /api/notifications`（通知端 8001） | 通知端收到的最终状态 |
| `GET /health` | 健康检查 |

## 目录结构

```
common/        # 框架无关的核心逻辑（事件、静默、发件箱、通知端去重）+ SQLite schema
app/           # FastAPI 告警控制台（后台 worker 线程）
notifier/      # FastAPI 本地通知端（丢回执模拟）
runner/        # 纯标准库 HTTP runner，复用 common，供无 PyPI 环境运行与自测
web/           # 两个网页（原生 HTML/CSS/JS，2s 自动刷新）
tests/test_outbox.py  # 发件箱调度/租约/并发交错的确定性测试
tests/e2e.py   # 端到端关键链路自测（真实 HTTP + SQLite，无第三方依赖）
Dockerfile / Dockerfile.notifier / docker-compose.yml
```

## 自测

```bash
python3 -I tests/test_outbox.py   # 调度器/租约/交错（纯 SQLite，秒级）
python3 -I tests/e2e.py           # 真实 HTTP + SQLite 端到端
```

`tests/test_outbox.py` 覆盖：同一指纹恢复不越过未确认触发、阻塞指纹不拖住其他指纹、
按入队顺序而非重试时间排序、两个 worker 并发零重复投递、租约超时同号重试、
worker 停止立即交还租约、进程中断后重启可重试、迟到成功/失败结果被栅栏丢弃、
两个独立连接抢同一行、多次触发/恢复跨 worker 的全局顺序。

`tests/e2e.py` 覆盖：健康检查与页面/静态资源、幂等/冲突/旧序拒绝、触发恢复全链路、
丢回执同号重试、静默期抑制触发但恢复照发、静默到期仅补发仍触发告警、
恢复后再触发新一轮、同指纹顺序投递、进程重启持久化不重不漏、非法载荷校验，
以及两个告警实例共享同一发件箱的并发投递（`ROLE=alert` 启动，真实 HTTP 交叉校验）。
