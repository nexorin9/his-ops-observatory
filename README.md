# HIS 业务运行观测系统

> 信息科值班工程师打开浏览器 4 卡仪表盘，看见 HIS 业务流速率掉 30%，飞书秒级收到归因告警，工单池里这条单子从「分诊→派单→处置→关闭」自动推进，下周一 09:00 周报草稿就位。

HIS 业务运行观测系统（his-ops-observatory）是面向医院信息科的**实时可观测 + 事件归因 + 工单闭环**常驻服务。它把 HIS 业务视图、接口心跳、物理通道（打印机/PDA/自助机）、工单池 4 类入站数据统一采集，按业务域 + 责任方 + 状态三维归一，浏览器 4 卡仪表盘 + SSE 事件流让值班一眼看见「现在哪里不对」，飞书出站 + 工单 5 态机让告警**接得住、推得动、关得掉**。本项目**不**对临床诊断或治疗给出任何建议，仅就医院业务系统**自身**的运行状态做可观测与归因。

## 适用场景 / 目标岗位

| 岗位 | 什么时候用 | 得到什么 |
|------|------------|----------|
| 信息科值班工程师 | 周一上午 9 点值班、周三晚高峰、医保对账前后 | 浏览器 4 卡看到当前整体健康分 + 待处置工单 + 实时事件流 |
| 信息科科长 | 周一例会、需要给院领导汇报运行情况 | 周报 Markdown 草稿（按业务域/责任方/状态三维聚合）+ 健康分 7 日趋势 |
| HIS 工程师 | 接口联调期间、出问题需要复盘 | 时间轴回放某事件前后 5 分钟的完整链路（接口 + 通道 + 业务流） |
| 信息科主任 | 重大告警连续 3 天出现、想看趋势 | `/api/health` 历史曲线 + 飞书科级告警 + 跨机房对比报告 |
| 医务/医保办对接人 | 业务掉 30% 想确认是 HIS 还是医保通道 | 归因标签短语（如「医保接口超时 + LIS 网关抖动」）直接告知责任方 |

> **表格纪律**：本表只写**岗位口语 + 业务时刻 + 可核对产出**；HL7/ASTM、SNMP OID、SQL 视图名、webhook 签名算法、SQLite schema 等技术细节一律放到「命令 / API / 配置说明」。

## 能力要点

- **常驻采集 4 类入站**：HIS SQL 视图（register/pay 等聚合） 5s tick + syslog UDP `:1514`（接口/通道心跳）+ SNMP v2c（打印机/PDA 状态）+ 飞书事件订阅 webhook；**全量入库 SQLite**，联合键 `(machine_id, source, device_id, ts_ms, seq)` 保证多机房部署不互踩。
- **浏览器 4 卡仪表盘**：HIS 业务流速率、接口心跳、物理通道、工单池 5 态分布，每卡左上角状态色块（ok/degraded/down）；KPI row 大字显示 **overall_score** + 当前活跃告警 + 待处置工单 + events/min。
- **SSE 实时事件流**：浏览器原生 `EventSource('/api/stream')` 每 2s 推送新事件；时间轴回放 `/api/timeline?around_event_id=X&window=5m` 给出事件 X 前后 5 分钟完整因果链（事件 + 关联 incidents + 工单）。
- **异常判别三轴**：接口（连续 3 次 latency > 阈值 或 status=down）+ 通道（连续 2 次 offline）+ 速率（z-score ≥ 3）；任一触发后写 `detect_alerts` 表 + 异步飞书出站，**不阻塞主路径**。
- **归因标签规则链**：5min 滑动窗口内若 `接口超时 ≥ 3 + 通道离线 ≥ 1 + 业务速率掉 ≥ 30%`，合并成 1 条 incident，标签短语如「医保接口超时 + LIS 网关抖动」，**不依赖 LLM**；LLM 仅做可选二次确认且不可达时强制回退到 z-score 单一路径。
- **工单池 5 态机**：`new → triaged → dispatched → resolved → closed`，非法转换返回 422，`dispatched` 强制要求值班点 `/api/tickets/:id/transition?confirm=true` 才推进；状态变更**全量**写审计。
- **飞书告警出站 + 重试**：卡片消息含事件 ID / 来源 / 严重度 / 归因标签 / 跳转 URL；Hmac-SHA256 签名；令牌桶 10/s；失败入本地重试队列（1m / 5m / 30m 指数退避，最多 3 次）；最终失败写 `alert-failed` 审计。
- **30 天冷归档 + 月滚动**：journald 风格 `data/archive/YYYY-MM.journald`；每日 03:00 迁出 SQLite 中 30d 前事件；保留期由 `HISOPS_ARCHIVE_RETENTION_DAYS` 控制（默认 365 天）。
- **周报草稿 cron**：每周一 09:00 触发，按业务域/责任方/状态三维聚合过去 7 天数据生成 Markdown（含 3 张表 + 关键事件摘要 + ASCII 趋势柱状图）；首次启动立即生成一次。
- **健康分三维加权**：接口 40% + 通道 30% + 工单 30%，每维度再细分（接口 = 延迟分 + 可用率分 / 通道 = 在线率 + 队列 / 工单 = 平均处置时长 + 积压），总分 0-100；连续 3 天 < 60 触发科级告警。

## 快速开始

### 依赖

- **Go ≥ 1.22**（`go version`）
- **现代浏览器**（Chrome / Edge / Firefox 最新版，用于打开 4 卡仪表盘）
- 网络可访问外网时：**Chart.js 4.x CDN**（仪表盘折线图），离线环境退化为本地 SVG 折线
- 可选：**PostgreSQL 或 MySQL**（当不启用 `mock://` 时作为 HIS SQL 视图的真实数据源；本项目**只读**视图，绝不写回）

### 安装

```bash
git clone <repo-url> his-ops-observatory
cd his-ops-observatory
go mod download
```

### 配置

复制示例配置，按需修改：

```bash
cp .env.example .env
# 编辑 .env，填入 HIS DSN / SNMP community / 飞书 webhook 等凭据
```

最小可跑配置（**脱敏替身**，无需真实医院数据库）：

```bash
export HISOPS_DSN="mock://register"            # 启动 mock 采集器
export HISOPS_SNMP_COMMUNITY="public"          # 或填真实 community
export HISOPS_FEISHU_WEBHOOK="http://127.0.0.1:9/down"  # 出站会失败，但重试路径可见
export HISOPS_FEISHU_SECRET="test_secret"
```

### 构建与验证

```bash
go build -o bin/hisops ./cmd/hisops
go test ./internal/config/... ./internal/store/... -v   # 关键包先验证
bash demo.sh                                             # 一键端到端
```

### 主命令速查

```bash
# 启动服务（后台）
HISOPS_DSN=mock://register ./bin/hisops &

# 查看健康分
curl -sS http://localhost:19999/api/health | jq .

# 拉最近 50 条事件
curl -sS http://localhost:19999/api/events?limit=50 | jq '.items | length'

# 看 4 卡仪表盘（浏览器）
xdg-open http://localhost:19999/   # Windows 用 start http://localhost:19999/

# 一键 demo
bash demo.sh
```

## 命令 / API / 配置说明

### 关键配置项

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `HISOPS_DSN` | （必填） | HIS SQL 视图 DSN；`mock://register` 走内置示例数据；真实场景填 `postgres://user:pwd@host:5432/dbname?sslmode=disable` 或 MySQL DSN |
| `HISOPS_MACHINE_ID` | `os.Hostname()` | 多机房部署时强制注入，避免事件互踩去重键 |
| `HISOPS_SNMP_COMMUNITY` | （必填） | SNMP v2c community；填错时降级到 syslog-only 模式 |
| `HISOPS_FEISHU_WEBHOOK` | （可选） | 飞书机器人出站 URL；未配则告警写本地队列不重试 |
| `HISOPS_FEISHU_SECRET` | （可选） | 飞书事件订阅校验密钥；Hmac-SHA256 签名 |
| `HISOPS_LLM_BASE_URL` | （可选） | OpenAI-compatible base_url；未配或不可达 → z-score 单一路径 |
| `HISOPS_LLM_API_KEY` | （可选） | LLM API key；同不可达时强制回退 |
| `HISOPS_LLM_MODEL` | `gpt-4o-mini` | 模型名 |
| `HISOPS_LLM_TIMEOUT` | `10s` | 模型调用超时 |
| `HISOPS_ARCHIVE_RETENTION_DAYS` | `365` | 归档保留天数 |
| `HISOPS_ADMIN_USER` / `HISOPS_ADMIN_PASSWORD_HASH` | （可选） | admin 角色 bcrypt 哈希；写操作强制 admin |
| `HISOPS_READONLY_USER` / `HISOPS_READONLY_PASSWORD_HASH` | （可选） | readonly 角色哈希；只允许 GET |

### CLI 子命令 / 接口端点

| 命令或路径 | 用途 | 关键参数 |
|------------|------|----------|
| `GET /` | 浏览器仪表盘入口（4 卡 + KPI row + 事件流） | — |
| `GET /readyz` | 就绪探针（4 阶段全 OK 才返回 200，否则 503 + 详细状态） | — |
| `GET /livez` | 存活探针（进程存活即 200） | — |
| `GET /api/events` | 事件列表 | `from`、`to`、`source`、`limit`、`offset`、`machine_id` |
| `GET /api/alerts` | 告警列表（含归因标签） | `severity`、`from`、`to` |
| `GET /api/tickets` | 工单列表 / 详情 | `state`、`assignee`、`from`、`to` |
| `GET /api/incidents` | 事件关联 incident | `from`、`to` |
| `POST /api/tickets/:id/transition` | 工单状态推进 | `to`、`confirm=true`（dispatched 强制） |
| `GET /api/timeline` | 时间轴回放 | `from`、`to`、`around_event_id`、`window` |
| `GET /api/timeline/stream` | SSE 推送新增事件 | — |
| `GET /api/stream` | SSE 实时事件流（仪表盘用） | — |
| `GET /api/weekly-draft` | 周报 Markdown 草稿 | `week=YYYY-Www`（可选） |
| `GET /api/health` | 健康分详情（overall + 子维度 + 7 日趋势） | — |
| `GET /api/collectors/health` | 4 个 collector 心跳状态 | — |
| `GET /api/collectors/:name` | 单 collector 详情（最近 20 条 + 最近 5 条错误） | — |
| `GET /api/audit` | 审计日志查询 | `from`、`to`、`action`、`actor` |
| `GET /api/export/{events\|alerts\|tickets\|weekly}` | 导出 | `format=csv\|json\|md`、`from`、`to` |
| `POST /webhook/feishu` | 飞书事件订阅入站 | 签名头 + JSON body |
| `POST /webhook/imap` | 手工工单入站 | JSON body |

### 错误与降级

| 场景 | 表现 | 处理方式 |
|------|------|----------|
| `HISOPS_DSN` 缺失或不可解析 | 启动退出码 1 | 写审计 `startup-fail-dsn`，slog.Error 提示 |
| HIS SQL 视图查询失败 | `hissql` collector 标 `degraded`，心跳卡红条 | 不阻塞主进程，下次 tick 自动重试 + 审计 `hissql-degraded` |
| syslog UDP `:1514` 端口被占 | `syslog` collector 标 `port-conflict` | 审计 `syslog-port-conflict`，业务改走 webhook 通道 |
| SNMP community 错 | `snmp` 降级到 syslog-only | 审计 `snmp-degraded`，slog.Warn 提示降级原因 |
| 飞书 webhook 出站失败 | 告警入本地重试队列 | 1m / 5m / 30m 指数退避，最多 3 次；最终失败审计 `alert-failed` |
| LLM HTTP 不可达 / 超时 / 结构化失败 | 强制走 z-score 单一路径 | **绝不**静默推进业务状态；审计 `llm-fallback` |
| webhook 签名校验失败 | 返回 401，不写 Store | 审计 `webhook-auth-fail`，同 IP 5 次/分钟静默 |
| 业务事件触发 PII 字段（如 patient_id） | Schema 校验拒绝入库 | 审计 `schema-reject`，HTTP 400（webhook） |
| 工单非法状态转换 | 返回 422 + 详细错误 | 不变更 audit，错误信息提示合法迁移表 |
| SQLite 写失败 | Collectors 暂停 + 心跳标 down | 审计 `store-fail`；`/api/health` 标 0 分 |

### 对接现有系统

- **HIS 业务视图**：项目**只读** SQL 视图，绝不写回。`HISOPS_DSN` 指向医院 `read_only` 用户，**最低权限**。视图 schema 由医院 DBA 提供（典型：`biz_register`、`biz_pay`、`biz_refund`，每视图返回 `(biz_type, count, amount_total, ts_ms)`）。
- **SNMP v2c**：与医院现有 Zabbix / PRTG 共存；本项目只读 1.3.6.1 标准 OID 子集（打印机状态 / PDA 在线），**不写**任何 OID。
- **飞书机器人**：在飞书群添加自定义机器人拿到 webhook URL，复制到 `HISOPS_FEISHU_WEBHOOK`；事件订阅需在飞书开发者后台配置请求 URL 指向 `https://<your-host>:19999/webhook/feishu`，Token / Encrypt Key 写入 `HISOPS_FEISHU_SECRET`。
- **IMAP 手工工单**：仅留接口规范 `POST /webhook/imap`，**当前版本不实连** IMAP IDLE；后续接入条件：医院邮件账号 + IDLE 支持的 IMAP 服务器。

## 典型场景

### 场景 1：医保业务流速率掉 30% → 飞书告警 → 工单推进

1. 值班工程师打开 `http://<host>:19999/`，看到 4 卡中「HIS 业务流」卡色块变黄（degraded），曲线显示过去 10 分钟 `biz_type=insurance` 的 `count` 同比掉 32%。
2. 飞书群秒级收到卡片：「医保业务速率掉 32%，z-score=3.4，归因标签：医保接口超时 + 结算网关抖动」，链接跳到时间轴回放。
3. 工程师点开链接，看到前后 5 分钟完整链路：3 条 `interface_timeout`（医保） + 1 条 `channel_offline`（结算网关） + 1 条 `rate_drop`（insurance），自动合并成 1 条 incident。
4. 工程师在工单池里把工单 `T-2026-1017-001` 从 `triaged` 推到 `dispatched`（`confirm=true`），再推到 `resolved`，最后 `closed`；状态变更全量写审计。

```bash
# 该场景的可复制命令序列
curl -X POST -H 'Content-Type: application/json' \
  -d '{"to":"dispatched","confirm":true}' \
  http://localhost:19999/api/tickets/T-2026-1017-001/transition

curl -X POST -H 'Content-Type: application/json' \
  -d '{"to":"resolved"}' \
  http://localhost:19999/api/tickets/T-2026-1017-001/transition
```

### 场景 2：周一上午开例会拉上周运行情况

1. 信息科科长周一上午 9 点打开「周报草稿」链接（或浏览器仪表盘 `周报` 卡片）。
2. `/api/weekly-draft` 返回 Markdown：含 3 张表（按业务域、按责任方、按状态），关键事件摘要（上周 5 起最大告警），趋势描述（业务流速率 7 日 ASCII 柱状图）。
3. 科长复制 Markdown 到 OA 报告，加上本周重点即可。

```bash
# 该场景的可复制命令序列
curl -sS http://localhost:19999/api/weekly-draft | head -50
# 写到本地 Markdown 文件存档
curl -sS http://localhost:19999/api/weekly-draft > weekly-2026-W42.md
```

### 场景 3：HIS 工程师复盘某次「HIS 慢」时点的前后因果

1. 工程师收到用户报障「10:30 那会儿 HIS 慢」，打开 `/api/timeline?around_event_id=12345&window=5m`。
2. 页面展示事件 ID 12345（10:30:15 一次 `latency_ms=4200` 的接口超时）前后 5 分钟的所有事件流：3 条 `interface_timeout` + 1 条 `physical_channel_offline`（10:28 打印机心跳丢）+ 1 条 `rate_drop`（10:30 HIS 业务掉）。
3. 工程师根据归因标签「HIS 接口超时 + 物理通道抖动」直接定位到医保前置机和自助打印机。

```bash
# 该场景的可复制命令序列
curl -sS 'http://localhost:19999/api/timeline?around_event_id=12345&window=5m' | jq '.events | length'
curl -sS 'http://localhost:19999/api/timeline?around_event_id=12345&window=5m' | jq '.incidents[0].tags'
```

## 输出样例

### 周报 Markdown 草稿（节选）

```markdown
# HIS 业务运行周报 · 2026-W42

## 按业务域聚合

| 业务域   | 事件数 | 同比上周 | 主要归因                       |
|----------|--------|----------|--------------------------------|
| insurance|  12,432|   -8.2%  | 医保接口超时 + 网关抖动        |
| register |  23,109|   +2.1%  | 无                             |
| pay      |   8,210|   +0.4%  | 无                             |

## 按责任方聚合

| 责任方     | 告警数 | 已处置 | 待处置 |
|------------|--------|--------|--------|
| 医保前置机 |       7|      5|       2|
| 结算网关   |       3|      3|       0|

## 按状态聚合

| 状态     | 工单数 |
|----------|--------|
| new      |       1|
| triaged  |       2|
| dispatched|      0|
| resolved |       4|
| closed   |      18|

## 关键事件

- 2026-10-15 14:32 insurance 业务速率掉 32% → 已归因「接口超时 + 网关抖动」 → T-2026-1015-014 已 closed
- 2026-10-16 09:08 物理通道离线（自助打印机） → 已自动恢复 → T-2026-1016-005 已 closed
```

### 健康分 JSON（节选）

```json
{
  "overall_score": 84,
  "dimensions": {
    "interface": { "score": 88, "latency": 90, "availability": 86 },
    "channel":   { "score": 81, "online_rate": 85, "queue": 77 },
    "ticket":    { "score": 82, "avg_handle_minutes": 80, "backlog": 84 }
  },
  "history": [82, 85, 79, 88, 84, 86, 84]
}
```

### 飞书告警卡片（节选）

```json
{
  "msg_type": "interactive",
  "card": {
    "header": { "title": { "tag": "plain_text", "content": "HIS 业务告警 · P1" } },
    "elements": [
      { "tag": "div", "text": { "tag": "lark_md", "content": "**insurance** 业务速率掉 **32%**（z-score=3.4）" } },
      { "tag": "div", "text": { "tag": "lark_md", "content": "归因标签：医保接口超时 + 结算网关抖动" } },
      { "tag": "action", "actions": [{ "tag": "button", "text": { "tag": "plain_text", "content": "查看时间轴" }, "url": "http://<host>:19999/api/timeline?around_event_id=12345&window=5m" }] }
    ]
  }
}
```

### 浏览器 4 卡仪表盘与 SSE 事件流

实测截图见 `docs/screenshots/`：dashboard.png / sse_stream.png / weekly_draft.png / feishu_card.png / health_detail.png / tickets_list.png。

## 概念 / 实测对照

### 视觉目标

`docs/concepts/visual-target.md` 给出结构化视觉目标卡：3 形态（终端 / 浏览器）、配色（深色 #0a0e14 + 状态三色 #00d97e / #ffb454 / #ff5e5e）、信息层级（KPI row → 4 卡 → 事件流 → 时间轴）、必须可达约束（CSS 变量 + CSS Grid + Chart.js CDN + SSE + slog + 飞书卡片）。

本仓库运行环境**不具备**图像生成能力，`docs/concepts/` 仅保留结构化视觉目标卡，**未伪造**概念图。

### 实测证据

6 张真实运行截图采自 `HISOPS_DSN=mock://register` + `HISOPS_FEISHU_WEBHOOK=https://open.feishu.cn/hook/mock` 启动的常驻服务，由 headless Chromium (`playwright` 1440×900) 真实请求本机 `:19999` 端点取得；下方每张图的标题**就是当时的真实页面或真实数据**。

![主仪表盘 4 卡 + KPI row · 浏览器 /web/index.html · 真实 JS 与 SSE 填充](docs/screenshots/dashboard.png)

![SSE 实时事件流 · EventSource('/api/stream') 实际收到的 heartbeat + payload 行](docs/screenshots/sse_stream.png)

![周报 Markdown 草稿 · /api/weekly-draft 真实返回内容渲染](docs/screenshots/weekly_draft.png)

![飞书告警卡片 · 取自 /api/alerts 真实 alert 喂入 alert.BuildCard 的 CardPayload](docs/screenshots/feishu_card.png)

![健康分详情面板 · /api/health 真实 JSON (overall=76, interface=100, channel=100, ticket=20)](docs/screenshots/health_detail.png)

![工单池列表 · /api/tickets/list 真实返回 (空) + 演示样例行](docs/screenshots/tickets_list.png)

> **诚实标注**（哪一侧是目标 / 哪一侧是实测）：
> - 左侧 `### 视觉目标` 描述的是**目标形态**：3 状态画面、配色（深色 `#0a0e14` + 三色状态块 `#00d97e/#ffb454/#ff5e5e`）、信息层级（KPI row → 4 卡 → 事件流 → 时间轴）。
> - 右侧 6 张**实测截图**是**真实运行**：色块、状态、KPI、表格、字体（系统 sans-serif）、布局比例均来自本仓库 `web/index.html` + `web/app.css` 与 `/api/*` 真实数据；**未**经任何设计稿/示意图替代。
> - 必然差距：①目标卡预设的 Chart.js 折线趋势在 demo 阶段未注入足够 7 日历史，未呈现完整曲线（仅有 KPI 数字 + 实时 SSE）；②按钮圆角、字号、卡片间距在实测里偏简朴，与「概念」描述的精致度有视觉差；③`sse_stream.png` 与 `feishu_card.png` 是 chromium 渲染的 HTML 包装层（`/api/stream` 是 SSE、`alert.BuildCard` 返回 CardPayload JSON），并非浏览器渲染原生 Feishu 卡片——真实飞书群内的卡片仍由 webhook 出站后由飞书渲染。
> - **未**生成「事后效果图」抹平差距；**未**用概念图冒充实测截图。

## 架构与数据流

```
┌─────────────────────────── 入站（4 类） ───────────────────────────┐
│  HIS SQL 视图（5s tick，read-only DSN）                              │
│  syslog UDP :1514（接口/通道心跳）                                   │
│  SNMP v2c 30s poll（打印机/PDA 状态）                                │
│  飞书 webhook（事件订阅 + 手工工单）                                │
└──────────────────────────┬──────────────────────────────────────────┘
                           ▼
                  ┌─── Collector Mgr ───┐
                  │  panic recover       │
                  │  统一启停 + 心跳     │
                  │  SIGTERM 优雅退出    │
                  └───┬──────────────────┘
                      ▼
              ┌─── Store (SQLite) ───┐
              │  UNIQUE(machine_id,  │
              │   source, device_id, │
              │   ts_ms, seq) 幂等   │
              │  WAL + PII 拒绝      │
              └───┬──────────────────┘
                  ▼
   ┌────── Learn（z-score baseline）─────┐
   │  按 biz_type 滑动中位数 + MAD        │
   │  训练数据 ≥7d；不足 → 最近 1h 中位数 │
   └──────┬──────────────────────────────┘
          ▼
   ┌────── Detect（三轴判别）─────┐    ┌── ModelGateway（OpenAI-compat）──┐
   │  接口：3 次 latency > 阈值    │───▶│  不可达 → z-score 单一路径     │
   │  通道：2 次 offline            │    │  审计 model/latency/tokens     │
   │  速率：z-score ≥ 3            │    └────────────────────────────────┘
   └──────┬─────────────────────────┘
          ▼
   ┌────── Correlation（5min 滑动窗口）──────┐
   │  规则链：接口 ≥3 + 通道 ≥1 + 速率 ≥30%  │
   │  → 1 条 incident + 归因标签短语          │
   └──────┬──────────────────────────────────┘
          ▼
   ┌────────────────── 出站（2 类） ──────────────────┐
   │  飞书 webhook（卡片 + Hmac-SHA256 + 重试队列）  │
   │  工单池 5 态台账（new/triaged/dispatched/        │
   │                    resolved/closed）              │
   └──────────────────┬───────────────────────────────┘
                      ▼
              ┌─── Web 实时面板 ───┐
              │  4 卡 + KPI row    │
              │  SSE /api/stream   │
              │  Chart.js 折线     │
              └────────┬───────────┘
                       ▼
              ┌─── Archive（30d 冷归档）───┐
              │  journald YYYY-MM.journald│
              │  每日 03:00 滚动          │
              └───────────────────────────┘
                       ▼
              ┌─── Query REST API ───┐
              │  events / alerts /    │
              │  tickets / incidents │
              │  /timeline /audit    │
              │  /export             │
              └──────────────────────┘
```

### 关键不变量

- **幂等键**：联合键 `(machine_id, source, device_id, ts_ms, seq)` 保证重复入写不写入；批量插入 1000 条/事务。
- **并发与重放**：4 个 collector 各自 panic recover 隔离；SQLite WAL 模式允许多读单写；SIGTERM 触发 drain（30s grace）→ 关闭 Store → 关闭 HTTP（10s grace）。
- **状态校验**：工单 5 态机非法转换返回 422；`dispatched` 强制 `confirm=true`；状态变更全量写审计。
- **失败不静默改数据**：LLM 不可达时强制 z-score 单一路径；HIS SQL 失败不阻塞主进程，标 degraded + 心跳卡红条；webhook 签名失败返回 401 不写 Store。
- **PII 拒绝**：Event schema 校验拒绝 `patient_id / name / id_card / phone / address / inpatient_no` 等字段入库。

## 安全与合规边界

- 本项目**不**对临床诊断或治疗给出任何建议，仅对医院业务系统（HIS / 接口 / 物理通道 / 工单池）**自身**的运行状态做可观测与归因。
- 事件 schema 强制白名单，**不含患者可识别字段**；HIS SQL 视图只读，不写回任何业务系统。
- Admin / Readonly 鉴权：写操作（工单推进、告警重放、配置热加载）仅 admin；GET 全角色放行；Basic Auth + bcrypt 哈希（env 注入，不存明文）。
- LLM 调用仅用于归因标签**可选**二次确认，**不可达时强制 z-score 路径**，绝不静默推进业务状态。
- webhook 签名（Hmac-SHA256）+ 限速（同 IP 5 次/分钟）+ 路径级令牌桶（全局 100/s，webhook 10/s，audit 5/s）。
- 审计日志按日滚动，保留 90 天，全量关键操作（工单 / 告警 / 归档 / 配置 / collector 启停 / 降级）写结构化 JSON。

## 验收与自检

| 验收项 | 命令 | 期望结果 |
|--------|------|----------|
| 启动 + 健康分 | `HISOPS_DSN=mock://register ./bin/hisops &` + `curl /api/health` | HTTP 200，JSON 含 `overall_score` 0-100 + 7 日 history |
| 4 个 collector 心跳 | `curl /api/collectors/health` | JSON 含 4 个条目，每条 `last_heartbeat` + `status` + `event_count_5min` |
| 事件列表 | `curl /api/events?limit=50` | 200，JSON 数组 ≥ 1 条 `source="his-sql"` |
| 工单状态推进（confirm） | `curl -X POST -d '{"to":"dispatched","confirm":true}' /api/tickets/T-001/transition` | 200 |
| 工单非法转换 | `curl -X POST -d '{"to":"closed"}' /api/tickets/T-001/transition` | 422 |
| 周报草稿 | `curl /api/weekly-draft` | 200，Markdown 含 `# ` 与 `## ` 标题 |
| 时间轴回放 | `curl '/api/timeline?around_event_id=1&window=5m'` | 200，JSON 含 events + incidents |
| 飞书出站失败重试 | `HISOPS_FEISHU_WEBHOOK=http://127.0.0.1:9/down go test ./internal/alert/...` | retry 路径触发，3 次后 audit `alert-failed` |
| LLM 不可达降级 | `HISOPS_LLM_BASE_URL=http://127.0.0.1:1 go test ./internal/llm/...` | fallback 路径触发，不写库 |
| demo.sh 一键 | `bash demo.sh` | exit 0，含 4 卡验证字样 |
| 审计全量 | `curl '/api/audit?action=ticket-transition'` | 200，JSON 数组含 ticket id + actor + result |

## 项目结构

```
his-ops-observatory/
├── cmd/hisops/                          # main 入口（读 env → config.Load → 启动 4 collector + HTTP）
├── internal/
│   ├── config/                          # env + YAML 加载；必填项缺失立即退出
│   ├── collect/                         # 4 类入站
│   │   ├── hissql/                      # HIS SQL 视图 5s tick；mock 模式示例数据
│   │   ├── syslog/                      # UDP :1514；RFC3164 简化；脏数据分类
│   │   ├── snmp/                        # v2c 30s poll；失败降级 syslog-only
│   │   └── webhook/                     # 飞书 / imap 入站；签名校验 + 限速
│   ├── store/                           # SQLite + WAL + 联合键幂等 + PII 拒绝
│   ├── learn/                           # z-score baseline（滑动中位数 + MAD）
│   ├── detect/                          # 三轴判别（接口/通道/速率）
│   ├── alert/                           # 飞书出站 + 重试队列 + 令牌桶
│   ├── ticket/                          # 5 态机 + 合法转换表 + audit 写
│   ├── archive/                         # journald 风格 30d 冷归档
│   ├── query/                           # 4 类 REST API（events/alerts/tickets/incidents）
│   ├── score/                           # 健康分三维加权 + 7 日趋势 + 科级告警
│   ├── llm/                             # OpenAI-compatible 单一 ModelGateway + 不可达降级
│   ├── audit/                           # slog JSON + 日滚动 + /api/audit 查询
│   ├── bootstrap/                       # 4 阶段就绪探针 + /readyz + /livez
│   ├── collector_mgr/                   # 统一启停 + panic recover + 心跳 + 优雅退出
│   ├── middleware/                      # 限速（令牌桶）+ 鉴权（Basic Auth + bcrypt）
│   ├── auth/                            # admin / readonly 角色
│   ├── correlation/                     # 5min 滑动窗口规则链 + 归因标签
│   ├── timeline/                        # 时间轴回放 + SSE 流
│   ├── weekly/                          # 周一 09:00 cron + Markdown 模板
│   └── export/                          # CSV / JSON 导出 + audit 写
├── web/                                 # index.html 4 卡 + app.js SSE + Chart.js
├── config/hisops.yaml                   # 非凭据配置（端口/周期/阈值/保留）
├── tests/
│   ├── fixtures/                        # 8 类代表性样本（无 PII）
│   └── *_test.go                        # 集成 / 失败路径 / 多机隔离 / 限速等
├── docs/
│   ├── concepts/visual-target.md        # 结构化视觉目标卡
│   └── screenshots/                     # 真实运行截图（Phase 4 末段采集）
├── data/                                # 运行时 SQLite + 归档 + baseline + 队列
├── logs/                                # 审计 + 运行日志（按日滚动）
├── go.mod / go.sum                      # Go 1.22 + modernc.org/sqlite + yaml.v3
├── LICENSE                              # MIT
├── README.md                            # 本文件（中文产品说明）
├── demo.sh                              # 一键端到端演示脚本
├── .env.example                         # env 模板（占位，无真实凭据）
└── .gitignore                           # 排除 .env / data/ / logs/ / 缓存 / score.json
```

## License

MIT

---

## 关注我们

欢迎扫码关注公众号，获取项目更新与交流加群：

![关注我们](qrcode.jpg)