#!/usr/bin/env bash
# demo.sh — 一键端到端演示 his-ops-observatory。
#
# 设计原则：
#   1. 不依赖真实 HIS 数据库 / 真实打印机 / 真实 Feishu 凭据 —— 用 mock:// 与
#      黑洞 webhook URL 走完整 9 阶段主路径，让评审/CI 可以无副作用地跑通。
#   2. 复用仓库内已构建的 hisops.exe，避免每次 demo 重新 go build。
#   3. 灌 6 条 syslog (UDP) + 4 条 Feishu 签名 webhook,触发采集→学习→检测。
#   4. 用 3 个公开 HTTP 端点做"黑盒"验收：/api/events 行数、/api/health
#      综合分区间、/api/weekly-draft 含 Markdown 头。
#   5. 失败时打印日志路径 + 保留 PID 便于排查；通过后清干净数据/进程。
#
# 用法：
#   cd his-ops-observatory
#   ./demo.sh                    # 全量演示
#   HISOPS_PORT=29999 ./demo.sh  # 自定义端口（避免与已有 19999 冲突）
#   KEEP_DB=1 ./demo.sh          # 演示完成后保留 data/，便于人工翻 DB
#
# 退出码：0 = 全程通过；非 0 = 任意一步失败，详见终端回显。

set -euo pipefail

# ---------- 路径与常量 ----------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

HISOPS_PORT="${HISOPS_PORT:-19999}"
HISOPS_SYSLOG_ADDR="${HISOPS_SYSLOG_ADDR:-127.0.0.1:1514}"
HISOPS_FEISHU_WEBHOOK="${HISOPS_FEISHU_WEBHOOK:-http://127.0.0.1:9/down}"
HISOPS_FEISHU_SECRET="${HISOPS_FEISHU_SECRET:-demo-feishu-secret-not-for-prod}"
HISOPS_MACHINE_ID="${HISOPS_MACHINE_ID:-demo-machine}"

# T23 Basic Auth — demo uses plaintext-form env vars so curl can
# reuse the same credential. config.validateAuthHash accepts the
# `plain:<password>` shape specifically for dev/CI; the production
# wiring in .env.example uses sha256$<salt>$<digest>.
HISOPS_ADMIN_USER="${HISOPS_ADMIN_USER:-admin}"
HISOPS_ADMIN_PASSWORD_HASH="${HISOPS_ADMIN_PASSWORD_HASH:-plain:demo-admin-pw}"
HISOPS_READONLY_USER="${HISOPS_READONLY_USER:-viewer}"
HISOPS_READONLY_PASSWORD_HASH="${HISOPS_READONLY_PASSWORD_HASH:-plain:demo-viewer-pw}"
DEMO_ADMIN_CRED="$HISOPS_ADMIN_USER:demo-admin-pw"

LOG_DIR="$SCRIPT_DIR/logs"
DATA_DIR="$SCRIPT_DIR/data"
DEMO_LOG="$LOG_DIR/demo-hisops.log"
HISOPS_LOG="$LOG_DIR/demo-hisops.log"

mkdir -p "$LOG_DIR"

# ---------- 工具检测 ----------
log()  { printf '\033[1;36m[demo]\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31m[demo]\033[0m %s\n' "$*" >&2; exit 1; }
ok()   { printf '\033[1;32m[demo]\033[0m %s\n' "$*"; }

# 找到 python（用来发 syslog UDP + 算 Feishu HMAC-SHA256）。
# Windows 下的 WindowsApps 转发器把 `python3` 路由到 Microsoft Store 占位
# （退出码 49），因此优先用工作正常的 `python`（CPython 3.10+）。
PYTHON_BIN=""
for cand in python python3 py; do
  if command -v "$cand" >/dev/null 2>&1; then
    if "$cand" -c "import socket, hmac, hashlib, urllib.request" >/dev/null 2>&1; then
      PYTHON_BIN="$cand"
      break
    fi
  fi
done
if [[ -z "$PYTHON_BIN" ]]; then
  fail "需要 python (CPython 3.10+)：未找到可用的 python 解释器"
fi

# 找到 jq（用于解析 /api/events 与 /api/health 的 JSON 响应）
JQ_BIN=""
if command -v jq >/dev/null 2>&1; then
  JQ_BIN="jq"
fi

# 找 hisops 二进制：优先环境变量，其次 ./hisops.exe（Windows）/ ./hisops（POSIX）
HISOPS_BIN="${HISOPS_BIN:-}"
if [[ -z "$HISOPS_BIN" ]]; then
  if [[ -x "$SCRIPT_DIR/hisops.exe" ]]; then
    HISOPS_BIN="$SCRIPT_DIR/hisops.exe"
  elif [[ -x "$SCRIPT_DIR/hisops" ]]; then
    HISOPS_BIN="$SCRIPT_DIR/hisops"
  else
    fail "未找到 hisops 二进制；请先 go build -o hisops.exe ./cmd/hisops 或设置 HISOPS_BIN"
  fi
fi

# ---------- 1) 清场：杀旧进程 + 清旧数据 ----------
log "清理旧 hisops 进程 (port $HISOPS_PORT) ..."
if command -v tasklist >/dev/null 2>&1; then
  # Windows
  cmd //c "taskkill /F /IM hisops.exe /T" >/dev/null 2>&1 || true
elif command -v pgrep >/dev/null 2>&1; then
  pgrep -f "hisops($| )" | xargs -r kill -9 2>/dev/null || true
fi

# 等端口空出
for _ in $(seq 1 20); do
  if ! (echo >/dev/tcp/127.0.0.1/$HISOPS_PORT) >/dev/null 2>&1; then
    break
  fi
  sleep 0.3
done

if [[ "${KEEP_DB:-0}" != "1" ]]; then
  log "清理 $DATA_DIR (除 logs 归档) ..."
  rm -f "$DATA_DIR/hisops.db" "$DATA_DIR/hisops.db-shm" "$DATA_DIR/hisops.db-wal" \
        "$DATA_DIR/alert_queue.db" "$DATA_DIR/alert_queue.db-shm" "$DATA_DIR/alert_queue.db-wal" \
        "$DATA_DIR/incidents.db" "$DATA_DIR/incidents.db-shm" "$DATA_DIR/incidents.db-wal" \
        "$DATA_DIR/tickets.db" "$DATA_DIR/tickets.db-shm" "$DATA_DIR/tickets.db-wal" \
        "$DATA_DIR/learn-smoke.db" "$DATA_DIR/learn-smoke.db-shm" "$DATA_DIR/learn-smoke.db-wal" \
        "$DATA_DIR/audit.log" "$DATA_DIR/detect_alerts.jsonl" \
        "$DATA_DIR/health_history.jsonl" "$DATA_DIR/baseline_register.json"
  rm -rf "$DATA_DIR/archive" "$DATA_DIR/weekly"
fi

# ---------- 2) 启动 hisops ----------
export HISOPS_DSN="mock://register"
export HISOPS_PORT
export HISOPS_SYSLOG_ADDR
export HISOPS_FEISHU_WEBHOOK
export HISOPS_FEISHU_SECRET
export HISOPS_MACHINE_ID
export HISOPS_LOG_LEVEL="${HISOPS_LOG_LEVEL:-info}"
export HISOPS_PROBE_MODE="${HISOPS_PROBE_MODE:-true}"
export HISOPS_ADMIN_USER
export HISOPS_ADMIN_PASSWORD_HASH
export HISOPS_READONLY_USER
export HISOPS_READONLY_PASSWORD_HASH

log "后台启动 hisops ..."
log "  bin     = $HISOPS_BIN"
log "  log     = $HISOPS_LOG"
log "  port    = $HISOPS_PORT"
log "  syslog  = $HISOPS_SYSLOG_ADDR"
log "  feishu  = $HISOPS_FEISHU_WEBHOOK (黑洞)"
log "  admin   = $HISOPS_ADMIN_USER / plain:***"

"$HISOPS_BIN" >"$HISOPS_LOG" 2>&1 &
HISOPS_PID=$!
trap 'log "清理 hisops (pid=$HISOPS_PID) ..."; kill -9 $HISOPS_PID 2>/dev/null || true; wait $HISOPS_PID 2>/dev/null || true' EXIT

# ---------- 3) 等就绪 ----------
log "等待 /healthz 200 ..."
ready=0
for i in $(seq 1 60); do
  if curl -fsS "http://127.0.0.1:$HISOPS_PORT/healthz" >/dev/null 2>&1; then
    ready=1
    ok "就绪 (第 ${i} 次心跳)"
    break
  fi
  # 进程崩溃?
  if ! kill -0 "$HISOPS_PID" 2>/dev/null; then
    fail "hisops 进程已退出，详见 $HISOPS_LOG"
  fi
  sleep 0.5
done
if [[ "$ready" != "1" ]]; then
  fail "等待 /healthz 超时 (30s)，详见 $HISOPS_LOG"
fi

# ---------- 4) 灌 6 条 syslog 样本 ----------
log "灌 6 条 syslog 样本到 $HISOPS_SYSLOG_ADDR ..."
SYSLOG_HOST="${HISOPS_SYSLOG_ADDR%:*}"
SYSLOG_PORT="${HISOPS_SYSLOG_ADDR##*:}"

"$PYTHON_BIN" - "$SYSLOG_HOST" "$SYSLOG_PORT" <<'PY'
import socket, sys, time
host, port = sys.argv[1], int(sys.argv[2])
sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
# 6 类典型 HIS 边缘设备 syslog，覆盖正常/异常/边界。
samples = [
    "<189>Oct 18 09:00:01 cashier-prn-01: status=ready toner=82 jobs=0",
    "<190>Oct 18 09:00:05 opd-printer-04: paper_jam tray=2 count=1",
    "<188>Oct 18 09:00:09 his-pda-12: battery=low (12%)",
    "<191>Oct 18 09:00:13 his-pda-08: heartbeat lost for 90s",
    "<189>Oct 18 09:00:18 ctrl-host: link up on port 24",
    "<190>Oct 18 09:00:22 bom-host: syslog started (build 2026-10-15)",
]
for s in samples:
    sock.sendto(s.encode("utf-8"), (host, port))
    time.sleep(0.05)
sock.close()
print("injected", len(samples), "syslog lines")
PY
ok "syslog 注入完成"

# ---------- 5) 灌 4 条 Feishu 签名 webhook ----------
log "灌 4 条 Feishu webhook 样本 ..."
"$PYTHON_BIN" - "$HISOPS_PORT" "$HISOPS_FEISHU_SECRET" <<'PY'
import hashlib, hmac, json, time, sys, urllib.request
port, secret = int(sys.argv[1]), sys.argv[2]

events = [
    {"schema": "2.0", "header": {"event_id": "ev_demo_001", "event_type": "im.message.receive_v1",
                                  "create_time": str(int(time.time())),
                                  "token": "demo_token", "app_id": "cli_demo"},
     "event": {"sender": {"sender_id": {"open_id": "ou_demo_a"}},
               "message": {"message_id": "om_demo_a", "chat_id": "oc_demo_a",
                           "chat_type": "group", "message_type": "text"}}},
    {"schema": "2.0", "header": {"event_id": "ev_demo_002", "event_type": "im.message.receive_v1",
                                  "create_time": str(int(time.time())),
                                  "token": "demo_token", "app_id": "cli_demo"},
     "event": {"sender": {"sender_id": {"open_id": "ou_demo_b"}},
               "message": {"message_id": "om_demo_b", "chat_id": "oc_demo_b",
                           "chat_type": "group", "message_type": "text"}}},
    {"schema": "2.0", "header": {"event_id": "ev_demo_003", "event_type": "im.message.receive_v1",
                                  "create_time": str(int(time.time())),
                                  "token": "demo_token", "app_id": "cli_demo"},
     "event": {"sender": {"sender_id": {"open_id": "ou_demo_c"}},
               "message": {"message_id": "om_demo_c", "chat_id": "oc_demo_c",
                           "chat_type": "p2p", "message_type": "text"}}},
    {"schema": "2.0", "header": {"event_id": "ev_demo_004", "event_type": "im.message.receive_v1",
                                  "create_time": str(int(time.time())),
                                  "token": "demo_token", "app_id": "cli_demo"},
     "event": {"sender": {"sender_id": {"open_id": "ou_demo_d"}},
               "message": {"message_id": "om_demo_d", "chat_id": "oc_demo_d",
                           "chat_type": "group", "message_type": "text"}}},
]
ok_count = 0
for ev in events:
    body = json.dumps(ev, separators=(",", ":")).encode("utf-8")
    ts = str(int(time.time()))
    sig = hmac.new(secret.encode("utf-8"), (ts + "\n").encode() + body, hashlib.sha256).hexdigest()
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/webhook/feishu", data=body, method="POST",
        headers={"Content-Type": "application/json",
                 "X-Feishu-Signature-Timestamp": ts,
                 "X-Feishu-Signature": sig})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            if r.status == 200:
                ok_count += 1
    except Exception as e:
        print("warn: feishu post failed:", e, file=sys.stderr)
    time.sleep(0.05)
print("injected", ok_count, "feishu webhooks")
PY

# 等 mock://register poll + learn baseline + detect loop
log "等待采集/学习/检测循环 (8s) ..."
sleep 8

# ---------- 6) 验收 3 个端点 ----------
# T23 Basic Auth: /api/* 全部走 admin/reader；demo 用 plain: 形式，
# 所以 curl 直接复用同一明文。
log "验收 /api/events (期望 >= 10 行) ..."
EVENTS_JSON="$(curl -fsS -u "$DEMO_ADMIN_CRED" "http://127.0.0.1:$HISOPS_PORT/api/events")"
if [[ -n "$JQ_BIN" ]]; then
  EVENTS_COUNT="$(printf '%s' "$EVENTS_JSON" | "$JQ_BIN" 'length')"
else
  # 简易回退：每条 event 都以 `{"source":` 开头。`|| true` 防止空响应
  # 触发 set -o pipefail 让 EVENTS_COUNT 变空（进而 [[ -lt ]] 比较失败）。
  EVENTS_COUNT="$(printf '%s' "$EVENTS_JSON" | grep -oE '\{[[:space:]]*"source":' | wc -l | tr -d ' ' || true)"
  EVENTS_COUNT="${EVENTS_COUNT:-0}"
fi
log "  /api/events 返回 $EVENTS_COUNT 条"
if [[ "$EVENTS_COUNT" -lt 10 ]]; then
  fail "/api/events 行数 $EVENTS_COUNT < 10；first 500 chars: ${EVENTS_JSON:0:500}"
fi
ok "/api/events 验收通过 ($EVENTS_COUNT 条)"

log "验收 /api/health overall_score ∈ [0, 100] ..."
HEALTH_JSON="$(curl -fsS -u "$DEMO_ADMIN_CRED" "http://127.0.0.1:$HISOPS_PORT/api/health")"
if [[ -n "$JQ_BIN" ]]; then
  OVERALL="$(printf '%s' "$HEALTH_JSON" | "$JQ_BIN" -r '.overall_score // 0')"
else
  OVERALL="$(printf '%s' "$HEALTH_JSON" | grep -oE '"overall_score"[[:space:]]*:[[:space:]]*[0-9.]+' | head -1 | grep -oE '[0-9.]+$' || echo 0)"
fi
log "  /api/health overall_score = $OVERALL"
# 用 awk 做范围检查
if ! awk -v v="$OVERALL" 'BEGIN { exit !(v+0 >= 0 && v+0 <= 100) }'; then
  fail "/api/health overall_score=$OVERALL 不在 [0,100] 区间；body: ${HEALTH_JSON:0:500}"
fi
ok "/api/health 验收通过 (overall_score=$OVERALL)"

log "验收 /api/weekly-draft 含 Markdown 头 ..."
WEEKLY_BODY="$(curl -fsS -u "$DEMO_ADMIN_CRED" "http://127.0.0.1:$HISOPS_PORT/api/weekly-draft")"
# Markdown 头形式: "# " 或 "## " 开头；至少存在一处
if ! printf '%s' "$WEEKLY_BODY" | grep -qE '^#[[:space:]]'; then
  fail "/api/weekly-draft 不含 Markdown 头；first 500 chars: ${WEEKLY_BODY:0:500}"
fi
ok "/api/weekly-draft 验收通过 (含 Markdown 头)"

# ---------- 7) 关闭 + 清理 ----------
log "关闭 hisops (pid=$HISOPS_PID) ..."
kill -TERM "$HISOPS_PID" 2>/dev/null || true
# 等优雅退出
for _ in $(seq 1 10); do
  if ! kill -0 "$HISOPS_PID" 2>/dev/null; then
    break
  fi
  sleep 0.3
done
kill -9 "$HISOPS_PID" 2>/dev/null || true
wait "$HISOPS_PID" 2>/dev/null || true
trap - EXIT

# 清理 DB
if [[ "${KEEP_DB:-0}" != "1" ]]; then
  log "清理 $DATA_DIR ..."
  rm -f "$DATA_DIR/hisops.db" "$DATA_DIR/hisops.db-shm" "$DATA_DIR/hisops.db-wal" \
        "$DATA_DIR/alert_queue.db" "$DATA_DIR/alert_queue.db-shm" "$DATA_DIR/alert_queue.db-wal" \
        "$DATA_DIR/incidents.db" "$DATA_DIR/incidents.db-shm" "$DATA_DIR/incidents.db-wal" \
        "$DATA_DIR/tickets.db" "$DATA_DIR/tickets.db-shm" "$DATA_DIR/tickets.db-wal" \
        "$DATA_DIR/learn-smoke.db" "$DATA_DIR/learn-smoke.db-shm" "$DATA_DIR/learn-smoke.db-wal" \
        "$DATA_DIR/audit.log" "$DATA_DIR/detect_alerts.jsonl" \
        "$DATA_DIR/health_history.jsonl" "$DATA_DIR/baseline_register.json"
  rm -rf "$DATA_DIR/archive" "$DATA_DIR/weekly"
fi

# 关闭 trap 自带的清理（已手动清完）
echo
ok "============================================="
ok "  demo.sh 全部 6 步通过："
ok "    1) 启动 hisops (mock://register)"
ok "    2) 灌 6 条 syslog + 4 条 Feishu 签名 webhook"
ok "    3) 等待采集/学习/检测"
ok "    4) /api/events  ≥ 10 条         (实际 $EVENTS_COUNT)"
ok "    5) /api/health  overall_score  ∈ [0,100]   (实际 $OVERALL)"
ok "    6) /api/weekly-draft 含 Markdown 头"
ok "============================================="
exit 0
