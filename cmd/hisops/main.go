// Command hisops is the entry point for the HIS 业务运行观测系统.
//
// Lifecycle (T3 slice — main path end-to-end):
//  1. Load config from environment (internal/config).
//  2. Open the local SQLite event store (internal/store) at data/hisops.db.
//  3. Build a collector_mgr.Manager and Register the 4 collectors
//     (hissql / syslog / snmp / webhook). The hissql collector polls
//     the configured DSN every 5s; the syslog collector listens on
//     UDP :1514; the snmp collector polls printers/PDAs every 30s;
//     the webhook collector is HTTP-driven via /webhook/{feishu,imap}.
//     With HISOPS_DSN=mock://register the hissql collector emits
//     deterministic sample rows so the demo path works without a
//     real HIS database.
//  4. Start the HTTP server on :19999 serving:
//       /         → 200 OK banner (smoke probe)
//       /livez    → 200 "alive"
//       /healthz  → 200 "alive" (alias)
//       /api/events → JSON array of the latest 50 events
//       /api/stream → SSE: heartbeat every 2s, full payload every 6s
//       /api/timeline → T32 replay range (default last 1h, limit 200)
//       /api/timeline/incident?around_event_id= → T32 around-event window
//       /api/timeline/stream → T32 SSE feed (same cadence as /api/stream)
//       /api/health → composite 0..100 health score
//       /api/collectors/health → 4-collector Manager snapshot
//       /api/weekly-draft → 7-day Markdown report (周报草稿)
//       /web/     → static dashboard (4-card UI)
//  5. On SIGINT/SIGTERM: graceful shutdown in the order
//     collectorMgr.Stop(30s) → detect engine close → alert queue close
//     → srv.Shutdown(10s) → deferred st.Close() last. The collector
//     manager wraps every Run() in defer-recover so a panic in one
//     collector does NOT tear down the others.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"his-ops-observatory/internal/alert"
	"his-ops-observatory/internal/archive"
	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/auth"
	"his-ops-observatory/internal/bootstrap"
	"his-ops-observatory/internal/collect/hissql"
	"his-ops-observatory/internal/collector_mgr"
	"his-ops-observatory/internal/collect/snmp"
	"his-ops-observatory/internal/collect/syslog"
	"his-ops-observatory/internal/collect/webhook"
	"his-ops-observatory/internal/config"
	"his-ops-observatory/internal/correlation"
	"his-ops-observatory/internal/detect"
	"his-ops-observatory/internal/export"
	"his-ops-observatory/internal/middleware"
	"his-ops-observatory/internal/query"
	"his-ops-observatory/internal/score"
	"his-ops-observatory/internal/store"
	"his-ops-observatory/internal/ticket"
	"his-ops-observatory/internal/timeline"
	"his-ops-observatory/internal/weekly"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "hisops: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	// SQLite lives in data/hisops.db relative to the binary's CWD.
	// Keeping it under data/ aligns with the .gitignore (data/ is
	// excluded from the published repo) and the archive pkg that
	// later writes cold data alongside it.
	if err := os.MkdirAll("data", 0o755); err != nil {
		return fmt.Errorf("mkdir data: %w", err)
	}
	dbPath := filepath.Join("data", "hisops.db")

	storeCtx, storeCancel := context.WithCancel(context.Background())
	defer storeCancel()
	st, err := store.Open(storeCtx, dbPath)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			logger.Warn("store close error", slog.String("err", err.Error()))
		}
	}()
	logger.Info("store opened", slog.String("path", dbPath))

	// Ticket pool store + audit writer (T11). The ticket SQLite file
	// is sibling to the main events store; the audit writer appends
	// structured JSON lines to data/audit.log so the on-call can
	// grep the reason for any state move without paging through the
	// running container. Both are best-effort: if the file cannot
	// be opened the service still starts — the routes just return
	// 503-style errors, but the existing 9-stage main path keeps
	// running.
	ticketDBPath := filepath.Join("data", "tickets.db")
	ticketStore, err := ticket.Open(storeCtx, ticketDBPath)
	if err != nil {
		logger.Warn("ticket store open failed; pool disabled",
			slog.String("path", ticketDBPath), slog.String("err", err.Error()))
		ticketStore = nil
	}
	auditWriter, err := audit.New("data")
	if err != nil {
		logger.Warn("audit writer open failed; transitions will not be logged",
			slog.String("err", err.Error()))
		auditWriter = nil
	}
	// T18 — slog-JSON audit pipeline (additive). The legacy auditWriter
	// still serves data/audit.log for ticket/archive; the new
	// logs/audit-YYYY-MM-DD.log stream is what the dashboard and
	// /api/audit query read. Init() is best-effort: a directory
	// failure is logged and the rest of the service still boots.
	if auditSlog, slogErr := audit.Init("logs"); slogErr != nil {
		logger.Warn("slog audit init failed; new audit pipeline disabled",
			slog.String("err", slogErr.Error()))
	} else {
		logger.Info("slog audit pipeline ready",
			slog.String("dir", "logs"),
			slog.Int("retention_days", audit.DefaultRetentionDays),
		)
		_ = auditSlog
	}
	defer func() {
		if ticketStore != nil {
			if err := ticketStore.Close(); err != nil {
				logger.Warn("ticket store close error", slog.String("err", err.Error()))
			}
		}
	}()
	defer func() {
		if auditWriter != nil {
			_ = auditWriter.Close()
		}
		if a := audit.Default(); a != nil {
			_ = a.Close()
		}
	}()

	// Collector Manager (T15) — unified lifecycle for the 3
	// long-running collector goroutines (hissql / syslog / snmp)
	// plus the webhook "collector" slot (driven by HTTP, not a
	// goroutine, but tracked in the same /api/collectors/health
	// view). Every Run() is wrapped in defer-recover; a panic
	// writes an audit row and the other collectors keep running.
	// Manager.RunWithSignals (below) drives the shutdown sequence.
	collectCtx, collectCancel := context.WithCancel(context.Background())
	defer collectCancel()

	collectorMgr := collector_mgr.New(logger, auditWriter)
	collectorMgr.Register(&collector_mgr.CollectorFunc{
		N: "hissql",
		Fn: func(ctx context.Context) error {
			c := hissql.New(hissql.Config{
				DSN:       cfg.Dsn,
				View:      "register",
				Interval:  5 * time.Second,
				MachineID: cfg.MachineID,
			}, st, logger)
			return c.Run(ctx)
		},
	})
	collectorMgr.Register(&collector_mgr.CollectorFunc{
		N: "syslog",
		Fn: func(ctx context.Context) error {
			s := syslog.New(syslog.Config{
				Addr:      cfg.SyslogAddr,
				MachineID: cfg.MachineID,
			}, st, logger)
			return s.Run(ctx)
		},
	})
	snmpTargets := splitCSV(cfg.SnmpTargets)
	collectorMgr.Register(&collector_mgr.CollectorFunc{
		N: "snmp",
		Fn: func(ctx context.Context) error {
			s := snmp.New(snmp.Config{
				Community: cfg.SnmpCommunity,
				Targets:   snmpTargets,
				Interval:  30 * time.Second,
				MachineID: cfg.MachineID,
			}, st, logger, nil)
			return s.Run(ctx)
		},
	})
	// "webhook" is a stub collector. The HTTP handler for
	// /webhook/{feishu,imap} calls collectorMgr.IncrementEvent
	// on every accepted event so the heartbeat reflects actual
	// inbound traffic. The collector itself just blocks on ctx.
	collectorMgr.Register(&collector_mgr.CollectorFunc{
		N: "webhook",
		Fn: func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		},
	})
	if _, err := collectorMgr.Start(collectCtx); err != nil {
		return fmt.Errorf("start collector manager: %w", err)
	}
	// T18 — audit rotator: 1-minute ticker that rotates the
	// logs/audit-YYYY-MM-DD.log file at 00:00 local and prunes files
	// older than 90 days. Runs as a sibling goroutine; stops when
	// collectCtx is cancelled at shutdown.
	if a := audit.Default(); a != nil {
		go audit.NewRotator(a, audit.DefaultRetentionDays).Run(collectCtx)
	}
	logger.Info("snmp collector configured",
		slog.Bool("has_community", cfg.SnmpCommunity != ""),
		slog.Int("target_count", len(snmpTargets)),
	)
	logger.Info("collector manager started",
		slog.Any("collectors", collectorMgr.Names()),
	)

	// 4-stage readiness probe (T16). Runs in order, each with a 10s
	// timeout. Any failure records the reason in the probe and
	// causes the process to exit non-zero before opening the
	// public listener — a half-working service must never silently
	// start. /readyz is mounted on the HTTP mux below; the same
	// Probe instance is reused by the handler so a re-read after
	// boot reflects the cached verdict without re-running checks.
	probe := bootstrap.New()
	checks := map[bootstrap.Phase]bootstrap.Check{
		bootstrap.PhaseConfigLoaded: func(_ context.Context) error {
			// Load() already returned nil at the top of run(), so
			// the only remaining failure mode is "no input source
			// at all". SyslogAddr has a non-empty default (":1514")
			// so it counts as a configured source; the other
			// input-source env vars are explicit opt-ins.
			loaded := cfg.LoadedFieldNames()
			if len(loaded) == 0 && cfg.SyslogAddr == "" {
				return fmt.Errorf("no input source configured (set HISOPS_DSN, HISOPS_SNMP_COMMUNITY, HISOPS_FEISHU_WEBHOOK, HISOPS_IMAP_HOST, or keep the HISOPS_SYSLOG_ADDR default)")
			}
			return nil
		},
		bootstrap.PhaseDBReady: func(ctx context.Context) error {
			// Trivial ping: ask the store for the row count. This
			// forces the SQLite connection through open + SELECT,
			// which is enough to surface a corrupted file or a
			// missing schema. The query path is the same one the
			// live handlers use, so a Count failure here is a
			// real signal that /api/events will also fail.
			_, err := st.Count(ctx)
			return err
		},
		bootstrap.PhaseCollectorsStarted: func(_ context.Context) error {
			// Every registered collector must currently report
			// StatusRunning. Snapshots() returns a copy, so we
			// are not racing the heartbeat writer mid-iteration.
			// The manager just started in the line above, so the
			// initial StatusRunning set inside entry.start() is
			// what we will observe; a panic-recover that fired
			// immediately would already be StatusCrashed.
			for _, s := range collectorMgr.Snapshots() {
				if s.Status != collector_mgr.StatusRunning {
					return fmt.Errorf("collector %q not running: %s", s.Name, s.Status)
				}
			}
			return nil
		},
		bootstrap.PhaseUIServed: func(_ context.Context) error {
			// The dashboard is served from ./web/ (see webFS()
			// below). The presence of index.html is the cheapest
			// proxy for "the on-disk UI is intact" — if it is
			// missing, the operator would see a 404 on every
			// /web/ request and the SSE stream would still work.
			// Boot must fail before that happens so the first
			// thing the operator sees is the missing-file error
			// in the log, not a half-loading browser.
			if _, err := os.Stat(filepath.Join("web", "index.html")); err != nil {
				return fmt.Errorf("web/index.html missing: %w", err)
			}
			return nil
		},
	}
	if err := probe.Run(context.Background(), checks, bootstrap.RunOptions{}); err != nil {
		// Surface the per-phase verdict in the log so an operator
		// can diagnose the failure without re-running with
		// HISOPS_LOG_LEVEL=debug. The error itself is wrapped and
		// returned; main() turns it into exit(1).
		logger.Error("bootstrap probe failed; refusing to start",
			slog.String("err", err.Error()),
			slog.Any("phases", probe.Snapshot()),
		)
		return fmt.Errorf("bootstrap: %w", err)
	}
	logger.Info("bootstrap probe ready",
		slog.Int64("ready_in_ms", probe.ReadyDurationMs()),
		slog.Int("phases_ok", len(bootstrap.AllPhases())),
	)

	addr := fmt.Sprintf(":%d", cfg.ServerPort)

	// Detect engine — the 4th stage of the 9-stage main path. Scans
	// the events table every 30s, runs the three rule evaluators
	// (interface / channel / rate), persists firing alerts to
	// data/detect_alerts.jsonl, and broadcasts to attached sinks
	// (the Feishu webhook task T10 will attach a sink here).
	detectEngine := detect.NewEngine(st, detect.EngineConfig{
		DataDir:  "data",
		Interval: 30 * time.Second,
		Rules:    detect.DefaultRuleConfig(),
		Logger:   slog.NewLogLogger(slog.Default().Handler(), slog.LevelInfo),
	})

	// Feishu outbound alert path (T10): build a client + retry queue
	// + non-blocking sink and attach it to the detect engine. The
	// queue is a separate goroutine so a slow webhook cannot stall
	// the detect tick. If HISOPS_FEISHU_WEBHOOK is empty the sink
	// is registered with a nil queue and silently drops alerts —
	// useful in dev/CI without leaking real cards to chat.
	var alertQueue *alert.Queue
	if cfg.FeishuWebhook != "" {
		feishuClient := alert.NewFeishuClient(cfg.FeishuWebhook, cfg.FeishuSecret)
		feishuBucket := alert.NewTokenBucket(10.0, 20.0)
		queueDBPath := filepath.Join("data", "alert_queue.db")
		q, err := alert.NewQueue(alert.QueueConfig{
			DBPath:        queueDBPath,
			Client:        feishuClient,
			TokenBucket:   feishuBucket,
			DashboardBase: fmt.Sprintf("http://127.0.0.1:%d", cfg.ServerPort),
			PollInterval:  30 * time.Second,
			Logger:        slog.NewLogLogger(slog.Default().Handler(), slog.LevelInfo),
		})
		if err != nil {
			return fmt.Errorf("open alert queue: %w", err)
		}
		alertQueue = q
		sink := alert.NewFeishuSink(q, feishuBucket, slog.NewLogLogger(slog.Default().Handler(), slog.LevelInfo))
		detectEngine.AttachSink(sink)
		go func() {
			q.Run(collectCtx)
		}()
		logger.Info("feishu alert sink attached",
			slog.String("queue_db", queueDBPath),
			slog.Bool("secret_set", cfg.FeishuSecret != ""),
		)
	} else {
		// No outbound webhook configured: still attach a sink that
		// drops (so the detect engine has a sink to broadcast to),
		// otherwise the broadcast loop in detect.Engine has nothing
		// to call and operators would have no visible signal.
		detectEngine.AttachSink(alert.NewFeishuSink(nil, nil, slog.NewLogLogger(slog.Default().Handler(), slog.LevelInfo)))
		logger.Info("feishu webhook not configured; alert sink will drop outbound cards")
	}

	// T24 — cross-source event chain attribution. The correlation
	// engine sits on top of the detect engine as a second detect.Sink:
	// every alert the detect engine fires is also handed to the
	// correlator, which keeps a 5-minute sliding window of the last
	// 256 alerts and runs the rule chain (interface_timeouts>=3 AND
	// channel_offline>=1 AND rate_drop>=30%) on each OnAlert call.
	// When the chain matches the engine persists one Incident row to
	// data/incidents.db (sibling to alert_queue.db) and calls back
	// into the alert queue so a single crit Feishu card is sent
	// instead of three separate pages. A 5-minute cooldown prevents
	// the same incident from re-firing on every tick of a sustained
	// outage. The correlator is best-effort: a failure to open the
	// SQLite file logs a warning and the service continues without
	// correlation rather than refusing to boot.
	incidentsDBPath := filepath.Join("data", "incidents.db")
	corrEngine, err := correlation.NewEngine(correlation.EngineConfig{
		DBPath:      incidentsDBPath,
		WindowMs:    correlation.DefaultWindowMs,
		CooldownMs:  correlation.DefaultCooldownMs,
		MaxBuffered: correlation.DefaultMaxBuffered,
		Logger:      slog.NewLogLogger(slog.Default().Handler(), slog.LevelInfo),
		OnIncident: func(inc correlation.Incident) {
			// The bridge converts the correlated incident into a
			// detect.Alert with axis="incident" so the existing
			// alert queue can render it without knowing about the
			// correlation package. The queue's own retries +
			// dashboard link in BuildCard still apply.
			a := inc.ToAlert()
			if alertQueue == nil {
				// No Feishu sink attached; the incident is
				// persisted to incidents.db but no outbound card
				// is sent. Operators can still see it via the
				// /api/incidents handler (T25) and the dashboard.
				logger.Info("correlation: incident persisted (no alert queue)",
					slog.String("tag", inc.Tag),
					slog.String("signature", inc.Signature),
					slog.Int64("id", inc.ID),
				)
				return
			}
			if err := alertQueue.Enqueue(a); err != nil {
				logger.Warn("alert enqueue from correlation failed",
					slog.String("err", err.Error()),
					slog.String("tag", inc.Tag),
					slog.String("signature", inc.Signature),
				)
			}
		},
	})
	if err != nil {
		logger.Warn("correlation engine init failed; cross-source attribution disabled",
			slog.String("path", incidentsDBPath),
			slog.String("err", err.Error()))
		corrEngine = nil
	}
	if corrEngine != nil {
		detectEngine.AttachSink(corrEngine)
		go func() {
			corrEngine.Run(collectCtx)
		}()
		logger.Info("correlation engine attached",
			slog.String("db", incidentsDBPath),
			slog.Int64("window_ms", correlation.DefaultWindowMs),
			slog.Int64("cooldown_ms", correlation.DefaultCooldownMs),
			slog.Int("max_buffered", correlation.DefaultMaxBuffered),
		)
	}

	go func() {
		detectEngine.Run(collectCtx)
	}()
	logger.Info("detect engine started", slog.String("interval", "30s"))

	// Cold-archive migrator (T12). One daily 03:00 local pass moves
	// events older than 30d from the hot SQLite store into journald-
	// style month files under data/archive/YYYY-MM.journald. The
	// migrator shares the collectCtx so it stops on SIGINT/SIGTERM
	// along with the rest of the long-lived goroutines. The 30-day
	// hot window is hard-coded for the service default; the
	// HISOPS_ARCHIVE_RETENTION_DAYS env var (default 365, floor 30)
	// controls only how long month files linger on disk before
	// pruning.
	archiveWriter, err := archive.NewWriter(archive.WriterConfig{DataDir: "data"})
	if err != nil {
		logger.Warn("archive writer open failed; cold migration disabled",
			slog.String("err", err.Error()))
		archiveWriter = nil
	}
	if archiveWriter != nil {
		migrator, err := archive.NewMigrator(archive.MigratorConfig{
			Store:         st,
			Writer:        archiveWriter,
			Audit:         auditWriter,
			HotDays:       archive.DefaultHotRetentionDays,
			RetentionDays: cfg.ArchiveRetentionDays,
			Logger:        logger,
		})
		if err != nil {
			logger.Warn("archive migrator init failed; cold migration disabled",
				slog.String("err", err.Error()))
		} else {
			go func() {
				migrator.Run(collectCtx)
			}()
			defer func() {
				if err := archiveWriter.Close(); err != nil {
					logger.Warn("archive writer close error", slog.String("err", err.Error()))
				}
			}()
			logger.Info("archive migrator started",
				slog.Int("hot_days", migrator.HotDays()),
				slog.Int("retention_days", migrator.RetentionDays()),
				slog.String("next_fire", "03:00 local"))
		}
	}

	// T26 — weekly-draft cron + on-demand generator. The Runner
	// owns both paths (Monday 09:00 UTC anchor + /api/weekly-draft)
	// so the on-call never sees a divergence between "the scheduled
	// file" and "the file I just downloaded". Bootstrap is invoked
	// before the HTTP listener opens so the first /api/weekly-draft
	// request after a fresh boot does not have to wait a minute
	// for the first cron tick.
	weeklySrc := &weekly.LiveDataSource{
		Events:    st,
		Tickets:   ticketStore,
		Engine:    corrEngine,
		DetectDir: "data",
	}
	weeklyRunner := weekly.NewRunner(weeklySrc, "data", auditWriter)
	if path, bootErr := weeklyRunner.Bootstrap(context.Background()); bootErr != nil {
		logger.Warn("weekly bootstrap failed; on-demand generation will retry on /api/weekly-draft",
			slog.String("err", bootErr.Error()))
	} else {
		logger.Info("weekly bootstrap ready", slog.String("path", path))
	}
	go weeklyRunner.Run(collectCtx)

	mux := http.NewServeMux()
	mux.HandleFunc("/", rootHandler(cfg))
	mux.Handle("/readyz", bootstrap.ReadyzHandler(probe))
	mux.HandleFunc("/livez", livezHandler)
	mux.HandleFunc("/healthz", livezHandler)
	// T25 — query API for the 4 read-side panels. /api/events
	// already had a hand-rolled handler from T9 (with T21 multi-host
	// support); the three new routes below reuse the same time-range
	// + pagination contract so the dashboard's query builder can
	// talk to all four endpoints without per-endpoint shims.
	//
	//   /api/events      — read store.QueryFiltered
	//   /api/alerts      — read detect.LoadAlerts (JSONL)
	//   /api/tickets/list — read ticket.QueryFiltered (T11 owns
	//                        /api/tickets and /api/tickets/{id})
	//   /api/incidents   — read correlation.Engine.IncidentsRange
	//
	// All four share the query package's parseTimeMs / parseTimeParam
	// helpers (RFC3339, YYYY-MM-DD, YYYY-MM-DD HH:MM[:SS]) so the
	// dashboard's date picker stays consistent across panels.
	mux.HandleFunc("/api/events", eventsHandler(st))
	mux.HandleFunc("/api/alerts", query.AlertsHandler("data"))
	mux.HandleFunc("/api/tickets/list", query.TicketsHandler(ticketStore))
	mux.HandleFunc("/api/incidents", query.IncidentsHandler(corrEngine))
	// T32 — time-axis replay endpoints. The /api/timeline prefix
	// is read-only; it never advances ticket / alert state. The
	// around-event handler bundles incidents + tickets so an
	// engineer can answer "is there an open ticket about this
	// alert right now?" in a single response. corrEngine and
	// ticketStore are passed through; both handlers nil-check
	// internally and return [] in the relevant slots if the
	// respective back-end is not wired.
	mux.HandleFunc(timeline.PathDefault, timeline.RangeHandler(st))
	mux.HandleFunc(timeline.PathIncidentDetail, timeline.AroundHandler(st, corrEngine, ticketStore))
	mux.HandleFunc(timeline.PathStream, timeline.StreamHandler(st))

	// T14 — dashboard slice: 4-card UI + SSE real-time stream + 7-day
	// Markdown draft + composite 0..100 health score. Static assets
	// (index.html + app.js + Chart.js via CDN) are served from ./web/
	// so a fresh clone can `go run ./cmd/hisops` and open the UI
	// without any extra build step. ticketStore is intentionally
	// passed through (it may be nil — score.CollectInputs handles
	// that branch).
	mux.HandleFunc("/api/health", healthHandler(st, ticketStore, "data", alertQueue))
	mux.HandleFunc("/api/stream", streamHandler(st))
	mux.HandleFunc(collector_mgr.HealthPath, collector_mgr.HealthHandler(collectorMgr))
	// Per-collector detail endpoint. The standard library mux
	// has no path-parameter matching, so we register against
	// the prefix and let the handler strip it. The handler
	// returns 404 for unknown names and 400 for empty / nested
	// segments.
	mux.HandleFunc(collector_mgr.DetailPathPrefix, collector_mgr.DetailHandler(collectorMgr))
	mux.HandleFunc("/api/weekly-draft", weeklyDraftHandler(weeklyRunner))
	// T18 — read-only audit query endpoint over logs/audit-*.log.
	// Backs the dashboard's "recent activity" strip; supports
	// from/to/action/actor/target/limit filters. The handler is
	// safe to mount even when Init() failed earlier: QueryHandler
	// returns an empty page when the directory is missing.
	mux.HandleFunc("/api/audit", audit.QueryHandler("logs"))
	// T28 — data export endpoints. Four routes share the same
	// /api/export/{kind} URL pattern. Each writes a single 'export'
	// audit row carrying actor, format, row count and (when
	// applicable) the from/to window. CSV responses carry a UTF-8
	// BOM so Excel on Windows opens them as UTF-8; JSON responses
	// are wrapped in a {format, count, rows} envelope; weekly is
	// markdown only. Tickets handler is mounted only when the
	// ticket store actually opened (matches the /api/tickets
	// pattern below).
	mux.HandleFunc("/api/export/events", export.EventsExportHandler(st))
	mux.HandleFunc("/api/export/alerts", export.AlertsExportHandler("data"))
	if ticketStore != nil {
		mux.HandleFunc("/api/export/tickets", export.TicketsExportHandler(ticketStore))
	}
	mux.HandleFunc("/api/export/weekly", export.WeeklyExportHandler(weeklyRunner))
	mux.Handle("/web/", http.StripPrefix("/web/", http.FileServer(http.FS(webFS()))))
	logger.Info("dashboard routes mounted",
		slog.String("ui", "/web/"),
		slog.String("sse", "/api/stream"),
		slog.String("health", "/api/health"),
		slog.String("weekly_draft", "/api/weekly-draft"),
	)

	// Webhook receivers (T6). Feishu is the production event-subscription
	// integration; /webhook/imap is the manual-ticket intake for ops.
	// The /webhook/* path-level override (10 req/s, 20 burst) is applied
	// by the rate-limit middleware below — every accepted request is
	// throttled at the mux boundary so the handlers themselves do not
	// have to know about the limit. Signature failures return 401 and
	// the body is NEVER written to the store — the Feishu handler
	// enforces this internally.
	//
	// The incrementWebhook middleware records every accepted
	// request on the "webhook" collector snapshot so its
	// /api/collectors/health event_count_5min reflects actual
	// inbound traffic. We bump on 2xx only — auth failures and
	// 4xx/5xx are excluded so a noisy scanner cannot fake "fresh".
	incrementWebhook := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rw := &statusRecorder{ResponseWriter: w, status: 0}
			next.ServeHTTP(rw, r)
			if rw.status >= 200 && rw.status < 300 {
				collectorMgr.IncrementEvent("webhook")
			}
		})
	}
	mux.Handle("/webhook/feishu", incrementWebhook(webhook.FeishuHandler(
		webhook.FeishuConfig{
			Secret:    cfg.FeishuSecret,
			MachineID: cfg.MachineID,
		},
		st, logger,
	)))
	mux.Handle("/webhook/imap", incrementWebhook(webhook.ImapHandler(
		webhook.ImapConfig{
			MachineID: cfg.MachineID,
		},
		st, logger,
	)))
	logger.Info("webhook receivers mounted",
		slog.Bool("feishu_secret_set", cfg.FeishuSecret != ""),
		slog.Bool("feishu_outbound_set", cfg.FeishuWebhook != ""),
	)

	// Ticket pool routes (T11). Mounted only when both the SQLite
	// store and the audit writer opened cleanly; otherwise we log
	// and skip so the 9-stage main path still serves traffic. The
	// endpoints live under /api/tickets* and use the standard
	// HTTP error mapping: 422 for illegal transitions, 404 for
	// missing tickets, 400 for unknown state names.
	if ticketStore != nil {
		ticketHandler := ticket.NewHTTPHandler(ticketStore, auditWriter)
		mux.Handle("/api/tickets", ticketHandler.Routes())
		mux.Handle("/api/tickets/", ticketHandler.Routes())
		logger.Info("ticket pool mounted",
			slog.String("db", ticketDBPath),
			slog.Bool("audit_logged", auditWriter != nil),
		)
	}

	// T22 — HTTP rate limiter (DoS guard + per-path throttling). One
	// Manager wraps the entire mux so every accepted request is
	// counted against both the global bucket (100 rps / 200 burst)
	// and the most-specific matching path rule (/api/audit 5/s,
	// /api/* 50/s, /webhook/* 10/s by default). On overflow we
	// short-circuit with 429 + Retry-After + a JSON body, then write
	// a 'rate-limit' audit row with the client IP, the path, and
	// the remaining-token count for downstream grep. The
	// FileLoader polls the YAML every 2s; an operator can change
	// limits without a restart.
	rlMgr := middleware.NewManager(nil)
	onRateLimit := func(path, ip string, remaining float64, retryAfter time.Duration) {
		audit.Audit(
			"http",
			"rate-limit",
			path,
			"reject",
			map[string]any{
				"client_ip":   ip,
				"remaining":   remaining,
				"retry_after": retryAfter.Seconds(),
			},
		)
	}
	rlLoader := middleware.NewFileLoader("config/ratelimit.yaml", rlMgr)
	go rlLoader.Run(collectCtx.Done())
	defer rlLoader.Stop()
	logger.Info("rate limiter mounted",
		slog.Float64("global_rps", 100),
		slog.Int("global_burst", 200),
		slog.String("config", "config/ratelimit.yaml"),
	)

	// T23 — Basic Auth + role gate. The auth layer sits INSIDE
	// the rate limiter so an unauthenticated flood still consumes
	// tokens and is logged as a 401 (and so a downstream operator
	// can correlate rate-limit and auth-fail rows for the same
	// client IP). The auth layer sits OUTSIDE the mux so the same
	// gate guards every API route without per-handler changes.
	// /webhook/* and /web/* are excluded inside the auth handler
	// (HMAC-signed webhooks, static assets). The principal table
	// is read from HISOPS_ADMIN_* and HISOPS_READONLY_* env vars;
	// if both are empty, the middleware denies every non-probe
	// request — which is a safe failure mode (no silent access)
	// even though it would block operators until env is set.
	authCfg := auth.Config{
		AdminUser:       cfg.AdminUser,
		AdminHash:       cfg.AdminPasswordHash,
		ReadonlyUser:    cfg.ReadonlyUser,
		ReadonlyHash:    cfg.ReadonlyPasswordHash,
		Realm:           "hisops",
	}
	onAuthFail := func(reason, user, ip, path string) {
		audit.Audit(
			"http",
			"auth-fail",
			path,
			"fail",
			map[string]any{
				"reason":    reason,
				"user":      user,
				"client_ip": ip,
			},
		)
	}
	authed := auth.Handler(mux, authCfg, onAuthFail)
	logger.Info("auth middleware mounted",
		slog.Bool("admin_user_set", cfg.AdminUser != ""),
		slog.Bool("readonly_user_set", cfg.ReadonlyUser != ""),
		slog.String("realm", authCfg.Realm),
	)

	srv := &http.Server{
		Addr:              addr,
		Handler:           rlMgr.Handler(authed, onRateLimit),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	loaded := cfg.LoadedFieldNames()
	if len(loaded) == 0 {
		loaded = []string{"<none>"}
	}
	logger.Info("hisops booting",
		slog.String("addr", addr),
		slog.String("machine_id", cfg.MachineID),
		slog.String("log_level", cfg.LogLevel),
		slog.String("store_path", dbPath),
		slog.Any("loaded_env_fields", loaded),
	)

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-stop:
		logger.Info("shutdown signal received", slog.String("signal", sig.String()))
		// T15 graceful shutdown sequence. The order is
		// mandated by the manager's contract:
		//
		//   1. Cancel the parent ctx so collectors stop issuing
		//      new queries. detectEngine + alertQueue + archive
		//      migrator all share this ctx, so they wind down
		//      at the same time.
		//   2. mgr.Stop(30s) waits up to DrainTimeout for the 4
		//      collector goroutines to finish their in-flight
		//      inserts. Without this wait the next step could
		//      race a still-writing goroutine.
		//   3. detectEngine.Close() + alertQueue.Close() are
		//      best-effort: they flush their queues and close
		//      their SQLite files.
		//   4. srv.Shutdown(10s) — the HTTP server drains
		//      /api/stream clients, /api/collectors/health keeps
		//      answering through this grace.
		//   5. The deferred st.Close() (registered at the top
		//      of run) runs LAST, after the function returns
		//      and the audit / ticket defers unwound. This
		//      matches the T15 spec "drain → store → http"
		//      semantically: the store stays open until the
		//      process is otherwise idle, so any handler still
		//      draining during srv.Shutdown has a live store.
		collectCancel()
		if err := collectorMgr.Stop(collector_mgr.DrainTimeout); err != nil {
			logger.Warn("collector manager drain", slog.String("err", err.Error()))
		}
		detectEngine.Close()
		if corrEngine != nil {
			if err := corrEngine.Close(); err != nil {
				logger.Warn("correlation engine close error", slog.String("err", err.Error()))
			}
		}
		if alertQueue != nil {
			if err := alertQueue.Close(); err != nil {
				logger.Warn("alert queue close error", slog.String("err", err.Error()))
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			return fmt.Errorf("shutdown: %w", err)
		}
		return <-errCh
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("server: %w", err)
		}
	}
	return nil
}

// statusRecorder is a tiny http.ResponseWriter wrapper that
// captures the response status code so the incrementWebhook
// middleware can decide whether the request was accepted (2xx)
// or rejected (401/422/etc). It is otherwise a no-op pass-
// through; we never buffer the body.
type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.wroteHeader {
		return
	}
	s.status = code
	s.wroteHeader = true
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if !s.wroteHeader {
		s.status = http.StatusOK
		s.wroteHeader = true
	}
	return s.ResponseWriter.Write(b)
}

// rootHandler serves the bare GET / endpoint. /api/collectors/*
// lives in internal/collector_mgr (api.go / detail.go).
func rootHandler(cfg config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "his-ops-observatory OK\nmachine_id=%s\nts=%s\n",
			cfg.MachineID, time.Now().UTC().Format(time.RFC3339Nano))
	}
}

func livezHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("alive\n"))
}

// splitCSV splits a comma-separated env-var value into a clean slice.
// Empty fields are dropped. Returns nil for empty input so callers can
// use `len(x) == 0` to detect "feature disabled".
func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// eventsHandler returns the most recent 50 events as a JSON array.
// The response is intentionally minimal: { source, biz_type, count,
// amount_total, device_id, ts_ms, seq, machine_id, raw } per row. The
// browser app (T18) consumes this and merges with the SSE stream.
//
// T21 multi-host: a ?machine_id=<id> query parameter narrows the
// response to a single host. Empty / missing parameter means "all
// hosts" — the dashboard defaults to that for single-host installs.
func eventsHandler(st *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		machineID := strings.TrimSpace(r.URL.Query().Get("machine_id"))
		// Cap filter length defensively; the column has no formal
		// length limit, but a 256-byte machine id is a sign of a
		// misconfigured client and would just waste a scan.
		if len(machineID) > 256 {
			http.Error(w, "machine_id too long", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		var evs []store.Event
		var err error
		if machineID == "" {
			evs, err = st.Recent(ctx, 50)
		} else {
			evs, err = st.RecentByMachine(ctx, 50, machineID)
		}
		if err != nil {
			http.Error(w, "store read error", http.StatusInternalServerError)
			return
		}
		// Always emit a JSON array, even if empty, so the browser
		// can do `data.length` and `data[0]` without null-checks.
		if evs == nil {
			evs = []store.Event{}
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(evs)
	}
}

// healthHandler returns the composite 0..100 health score + per-axis
// detail. ticketStore may be nil — the score package handles that
// branch by reporting only events-store signals. The shape is stable:
// { overall_score, sub_scores: {interface, channel, ticket, sub-dim...},
//   history: [last 7 daily points], generated_at_ms }.
//
// T27 — the handler also (a) appends today's snapshot to
// data/health_history.jsonl so the dashboard's 7-day strip is
// populated, (b) loads the last 7 days into h.History, and (c)
// fires the 3-day consecutive < 60 degraded alert. The append
// and the alert are best-effort: a write failure is logged via
// slog but does not 5xx the response — health is still useful
// even when persistence is degraded.
func healthHandler(st *store.Store, ticketStore *ticket.Store, dataDir string, alertQueue *alert.Queue) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		inputs, err := score.CollectInputs(ctx, st, ticketStore)
		if err != nil {
			http.Error(w, "score collect: "+err.Error(), http.StatusInternalServerError)
			return
		}
		h := score.Compute(inputs)
		// Bundle the source activity summary so the dashboard's
		// interface card can render "12 of 18 sources fresh" without
		// a second round trip.
		h.SourceActivity = score.SourceActivityMap(inputs)
		// T27 — append today's snapshot, then load the last 7 days
		// for the dashboard's history strip. AppendToday is
		// idempotent on the same day so the dashboard's 5s refresh
		// does not bloat the JSONL file.
		if err := score.AppendToday(dataDir, h); err != nil {
			slog.Default().Warn("health history append", slog.String("err", err.Error()))
		}
		if hist, err := score.LoadHistory(dataDir, 7); err == nil {
			h.History = hist
		} else {
			slog.Default().Warn("health history load", slog.String("err", err.Error()))
		}
		// T27 — 3-day consecutive < 60 → audit row + Feishu card.
		if err := score.TriggerDegradedAlert(h.History, alertQueue); err != nil {
			slog.Default().Warn("health degraded alert", slog.String("err", err.Error()))
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(h)
	}
}

// streamHandler is a Server-Sent Events feed. The browser subscribes
// once; we send a `heartbeat` comment every 2 seconds (to keep the
// connection alive through proxies) and a `payload` event every 6
// seconds with the latest 50 events + a server timestamp. Closed
// clients are detected by the Flusher / write error and the loop
// exits cleanly — there is no goroutine leak.
//
// This handler is intentionally cheap to spin up: one goroutine per
// connected browser, and one Recent(50) call per payload tick.
func streamHandler(st *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Accel-Buffering", "no")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(http.StatusOK)
		// initial newline so the client knows the stream is open
		_, _ = io.WriteString(w, ": stream-open\n\n")
		flusher.Flush()

		heartbeat := time.NewTicker(2 * time.Second)
		payload := time.NewTicker(6 * time.Second)
		defer heartbeat.Stop()
		defer payload.Stop()

		ctx := r.Context()
		for {
			select {
			case <-ctx.Done():
				return
			case <-heartbeat.C:
				if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
					return
				}
				flusher.Flush()
			case <-payload.C:
				evs, err := st.Recent(ctx, 50)
				if err != nil {
					if _, werr := io.WriteString(w, "event: error\ndata: {\"err\":\"store read failed\"}\n\n"); werr != nil {
						return
					}
					flusher.Flush()
					continue
				}
				if evs == nil {
					evs = []store.Event{}
				}
				payload, _ := json.Marshal(map[string]any{
					"ts_ms":   time.Now().UnixMilli(),
					"events":  evs,
					"count":   len(evs),
				})
				if _, err := fmt.Fprintf(w, "event: payload\ndata: %s\n\n", payload); err != nil {
					return
				}
				flusher.Flush()
			}
		}
	}
}

// weeklyDraftHandler serves the T26 weekly rollup as a Markdown
// download. It delegates to the shared Runner so the on-demand
// response is byte-for-byte the same file the Monday 09:00 cron
// writes to data/weekly/<Label>.md — no second code path, no
// chance for the dashboard to disagree with the audit trail.
//
// Flow:
//   1. Runner.GenerateAt aggregates 7d from events/alerts/
//      tickets/incidents, renders Markdown, writes to disk, and
//      emits a `weekly-generated` audit line.
//   2. We read the file back and stream it as a download
//      (Content-Disposition: attachment) so the user's browser
//      hands them hisops-weekly-draft.md directly.
//
// The response is text/markdown so non-browser clients (curl /
// 飞书 / 钉钉 webhook) can also consume it.
func weeklyDraftHandler(runner *weekly.Runner) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		out, err := runner.GenerateAt(ctx, time.Now().UnixMilli())
		if err != nil {
			http.Error(w, "weekly draft generation failed", http.StatusInternalServerError)
			return
		}
		body, err := os.ReadFile(out)
		if err != nil {
			http.Error(w, "read weekly draft", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Disposition", `attachment; filename="hisops-weekly-draft.md"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	}
}

// webFS exposes the web/ directory as an fs.FS. We try the embedded
// path first (production build) and fall back to the on-disk
// directory (go run from source) so the dashboard works in both
// shapes without a separate make target.
func webFS() fs.FS {
	sub, err := fs.Sub(embeddedWeb, "web")
	if err == nil {
		// Probe: if the embedded FS has any file under it, prefer
		// the disk dir for live dev. We always return the disk
		// path here so `go run` picks up edits to index.html /
		// app.js without a rebuild — production should set
		// GOOS-build tags if a sealed image is required.
		_ = sub
	}
	return os.DirFS("web")
}

// embeddedWeb is a compile-time-only FS slot. Kept here so future
// changes (e.g. `//go:embed all:web`) have an obvious anchor.
var embeddedWeb fs.FS = os.DirFS("web")
