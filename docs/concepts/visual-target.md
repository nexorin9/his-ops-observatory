# 视觉目标卡 · HIS 业务运行观测系统

> 本节为 Phase 1 Step 6 输出的结构化视觉目标卡。本仓库运行环境**不具备**图像生成能力，因此仅写目标卡本身，**不伪造**概念图；真实运行截图由 Phase 4 末段（task 33）采集到 `docs/screenshots/`，并在 README「概念 / 实测对照」诚实对照。

## 三形态对应

本产品是**常驻服务 + 浏览器实时面板**双形态：

| 形态 | 起始态 | 首个可用瞬间 | 成形态 |
|------|--------|--------------|--------|
| 终端会话 | `bash demo.sh` 后台启动，看到 `ready in 800ms` 与 4 个 collector 心跳 | `curl /api/collectors/health` 返回 4 个 `status=ok` 条目 | `tail -f logs/audit.log` 实时滚出结构化告警与状态推进 |
| 浏览器面板 | `http://<host>:19999/` 加载出深色骨架屏与 4 个灰底卡片 | 浏览器 4 卡填入首屏数据 + SSE 时间轴开始流动 | 周一上午值班打开即看到上周 3 段表格 + 健康分 + 5 态工单池 |

## 配色（CSS 变量，深色可观测风格）

```css
:root {
  --bg-primary:    #0a0e14;   /* 整体背景 */
  --bg-card:       #1a1f2e;   /* 卡片背景 */
  --bg-elevated:   #232a3d;   /* 浮层 / 表头 */
  --border-subtle: #2a3142;   /* 卡片描边 */

  --text-primary:  #e6edf3;   /* 主文字 */
  --text-secondary:#8b95a5;   /* 副文字 / 数值 */
  --text-muted:    #5a6478;   /* 占位 / 标签 */

  --accent-green:  #00d97e;   /* ok / 正常 */
  --accent-yellow: #ffb454;   /* degraded / 关注 */
  --accent-red:    #ff5e5e;   /* down / 告警 */
  --accent-blue:   #4a9eff;   /* 链接 / 跳转 */

  --font-stack:    "SF Mono", "JetBrains Mono", Consolas, ui-monospace, monospace;
  --font-display:  -apple-system, BlinkMacSystemFont, "PingFang SC", "Microsoft YaHei", system-ui, sans-serif;
}
```

## 信息层级

1. **第一眼**：4 张卡片顶部 KPI row —— **overall_score**（大字 + 颜色映射）+ **active alerts** + **open tickets** + **events/min**。
2. **第二眼**：4 张卡片（HIS 业务流速率 / 接口心跳 / 物理通道 / 工单池 5 态分布），每卡左上角小色块指示 ok/degraded/down。
3. **第三眼**：底部 SSE 事件流面板，时间戳 + 来源 + 严重度 + 归因标签，倒序滚动，可暂停。
4. **可点击**：每个归因标签、每条工单、每个事件可点开时间轴回放窗口（前后 5 分钟）。

## 必须可达的约束

| 元素 | 依赖 | 是否当前可做 |
|------|------|--------------|
| 深色 CSS 变量主题 | 原生 CSS | 是 |
| CSS Grid 4 卡布局 | 原生 CSS | 是 |
| Chart.js 折线图 | CDN 引入（Chart.js 4.x） | 是（外网通则可用） |
| SSE `/api/stream` | `text/event-stream` 原生 | 是 |
| 结构化 JSON 日志 | `log/slog` Go 1.22 | 是 |
| 飞书卡片消息 | 出站 webhook POST | 是（mock 接收可用） |
| 浏览器时间轴回放 | 同源 SSE 复用 | 是 |
| 实时统计卡片 | 2s 轮询 + Chart.js 折线 | 是 |

> **禁止**出现依赖里没有的能力：WebGL 3D、Three.js 拓扑、Lottie 动画、emoji 当图标、浏览器默认裸样式按钮。

## 与实测的诚实差距

- 目标卡假设 UI 细节与最终 `web/index.html` 一一对应，但实际页面由 Phase 4 任务 T14 / T33 落地，可能在字号、对齐、卡片间距上略有差异。
- 配色方案（深色 + 状态三色）是**目标**，实际实现的 CSS 变量与目标一致即可视为达成。
- 目标假设 **Chart.js 已通过 CDN 引入**；若运行环境无法访问 CDN，最终实现会退化为本地 SVG 折线，仍在「必须可达」范围内。

诚实标注由 `docs/screenshots/` 实测证据段落承担，**禁止**事后生成「效果图」来抹平差距。