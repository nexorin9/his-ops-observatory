# HIS Operations Observatory

> Real-time observability + event correlation + ticket lifecycle for the hospital IT department.

A resident Go service (port `19999`) for hospital information-system engineers. It ingests four streams — HIS SQL views (read-only aggregates from `register` / `pay` / etc.), syslog UDP `:1514` interface heartbeats, SNMP v2c device polling, and Feishu event-subscription webhooks — normalizes them into a single event timeline, runs z-score anomaly detection plus a 5-minute sliding-window rule chain for attribution, and exposes a 4-card browser dashboard with SSE event stream. A 5-state ticket pool (`new → triaged → dispatched → resolved → closed`) plus Hmac-SHA256-signed Feishu outbound alerts with an exponential retry queue close the loop: an alert is pushed, attributed, owned, and resolved on Monday morning's weekly draft.

## Who and when

| Role | When | What they get |
|------|------|---------------|
| On-call IT engineer | 09:00 weekday shifts, weeknight peak, pre/post insurance reconciliation | 4-card dashboard: overall health score, open alerts, open tickets, events/min |
| IT section lead | Monday standups, leadership briefings | Markdown weekly draft aggregated by domain / responsible team / status |
| HIS integration engineer | Interface commissioning, incident review | Timeline replay of a single event's 5-minute causality chain |
| IT director | 3+ consecutive alerts, trend questions | 7-day health curve, departmental alerts, multi-room comparison |

The product **does not** produce clinical diagnosis or treatment guidance; it observes the operation of the hospital's own information systems and attributes incidents to responsible teams.

## Core capabilities

- **Four-stream resident ingest**: HIS SQL view (5s tick) + syslog UDP `:1514` + SNMP v2c (30s poll) + Feishu event-subscription webhook; persisted to SQLite with a composite key `(machine_id, source, device_id, ts_ms, seq)` so multi-room deployments never collide.
- **Browser 4-card dashboard**: HIS business flow rate, interface heartbeats, physical channels, ticket 5-state distribution; each card carries a top-left status chip (ok/degraded/down); KPI row shows overall score + active alerts + open tickets + events/min.
- **SSE live event stream**: `EventSource('/api/stream')` pushes new events every 2 s; `/api/timeline?around_event_id=X&window=5m` replays the full chain around any chosen event.
- **Three-axis anomaly detection**: interface (3 consecutive latency-threshold breaches or status=down), channel (2 consecutive offline), rate (z-score ≥ 3); writes a row, queues an async Feishu alert — never blocks the main path.
- **Attribution rule chain**: 5-minute sliding window collapses `interface-timeout ≥ 3 ∧ channel-offline ≥ 1 ∧ business-rate-drop ≥ 30%` into one incident with a label such as `Insurance interface timeout + LIS gateway flap`; LLM is optional second confirmation only, and is force-fallback to z-score path when unreachable.
- **5-state ticket machine**: `new → triaged → dispatched → resolved → closed`; illegal transitions return 422; `dispatched` requires manual `/api/tickets/:id/transition?confirm=true`; every state change is written to audit log.
- **Feishu outbound + retry**: signed Hmac-SHA256 cards with event id / source / severity / attribution / link URL; token bucket 10/s; local retry queue (1 m / 5 m / 30 m exponential backoff, max 3); final failure writes `alert-failed` audit.
- **30-day cold archive + monthly rotation**: journald-style `data/archive/YYYY-MM.journald`; daily 03:00 migration of SQLite rows older than 30 d; retention governed by `HISOPS_ARCHIVE_RETENTION_DAYS` (default 365 d).
- **Weekly draft cron**: Mondays 09:00 by domain / responsible team / status; Markdown with 3 tables + key-event digest + ASCII sparkline; first run fires at startup.
- **Three-axis weighted health score**: interfaces 40 % + channels 30 % + tickets 30 %, each axis further decomposed (interface = latency + availability / channel = online-ratio + queue / ticket = mean-resolution + backlog); 0–100 total; 3 consecutive days < 60 triggers departmental alert.

## Quick Start

### Requirements

- Go ≥ 1.22
- Modern browser (Chrome / Edge / Firefox latest) for the 4-card dashboard
- Optional: PostgreSQL or MySQL (real HIS source); `mock://` mode works without it
- Outbound HTTPS to chart CDN when online; offline mode falls back to local SVG sparklines

### Install

```bash
git clone <repo-url> his-ops-observatory
cd his-ops-observatory
go mod download
```

### Configure (desensitized demo, no hospital DB needed)

```bash
cp .env.example .env
export HISOPS_DSN="mock://register"
export HISOPS_SNMP_COMMUNITY="public"
export HISOPS_FEISHU_WEBHOOK="http://127.0.0.1:9/down"
export HISOPS_FEISHU_SECRET="test_secret"
```

### Build, run, open

```bash
go build -o bin/hisops ./cmd/hisops
HISOPS_DSN=mock://register ./bin/hisops &
xdg-open http://localhost:19999/      # Windows: start http://localhost:19999/
bash demo.sh                         # full end-to-end walkthrough
```

The first screen is the 4-card dashboard; KPI row at the top, four cards below, live SSE event stream on the right. See `docs/concepts/visual-target.md` for the design target and `docs/screenshots/` for real captured runs.

## Repository structure

```
his-ops-observatory/
├── cmd/hisops/                # main entry (env → config.Load → 4 collectors + HTTP)
├── internal/                  # collectors, store, learn, detect, alert, ticket,
│                              #   archive, query, score, llm, audit, bootstrap,
│                              #   collector_mgr, middleware, auth, correlation,
│                              #   timeline, weekly, export
├── web/                       # index.html (4 cards) + app.js SSE + Chart.js
├── config/hisops.yaml         # non-secret config: port, periods, thresholds, retention
├── tests/                     # fixtures (8 representative samples, no PII) + *_test.go
├── docs/concepts/             # structured visual target card
├── docs/screenshots/          # real running captures
├── data/                      # runtime SQLite, archive, baseline, queues
├── logs/                      # audit + run logs, daily rollover
├── go.mod / go.sum            # Go 1.22 + modernc.org/sqlite + yaml.v3
├── README.md                  # full Chinese product description
├── README_EN.md               # this file
├── demo.sh                    # one-shot end-to-end demo
├── .env.example               # env template (placeholders only)
└── .gitignore                 # excludes .env / data/ / logs/ / caches / score.json
```

Full documentation: see `README.md` (Chinese).

---

## Follow Us

Scan the QR code to follow our official account for updates and community access:

![Follow Us](qrcode.jpg)