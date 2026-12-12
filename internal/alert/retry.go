// Package alert — retry.go: SQLite-backed outbound alert retry queue.
//
// When the Feishu webhook is slow or down, the Detect engine must
// keep ticking. We solve this with a small persistent queue:
//
//   - FeishuSink.OnAlert() inserts a row into data/alert_queue.db
//     and returns immediately.
//   - Queue.Run() ticks every poll interval, looks for due rows,
//     re-attempts the POST, and on success deletes the row.
//   - On failure, the row's attempt count increments and the
//     next_attempt_ms is pushed out by 1m / 5m / 30m (exponential).
//   - After 3 failed attempts the row is removed and an "alert-failed"
//     audit entry is written to logs/audit.log so an operator can
//     grep for the lost alert without paging through the running
//     process.
//
// SQLite gives us a few properties we want for free:
//   - Durability: a process crash leaves the rows; the next boot
//     picks them up and retries.
//   - Single-writer: with WAL mode, the detect goroutine (writes)
//     and the retry goroutine (reads/updates) never block each
//     other on the row-level lock.
//   - Cheap to ship: no external broker, no schema migration
//     framework — three CREATE TABLE statements and we're done.
//
// The payload is stored as a JSON blob (the same Feishu card body
// that BuildCard() produces) so re-tries do not re-derive the card
// at submit time. This matters when the Alert.WindowMs is short —
// by the time the retry fires, the engine tick that fired the
// original alert is long gone.
package alert

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"his-ops-observatory/internal/audit"
	"his-ops-observatory/internal/detect"
)

// BackoffSchedule is the retry delay sequence. Index = attempt number
// AFTER the failure (so attempt=0 means the row just failed for the
// first time and will be retried after 1m). Three slots = three
// retries; the 4th failure writes the audit 'alert-failed' line.
var BackoffSchedule = []time.Duration{
	1 * time.Minute,
	5 * time.Minute,
	30 * time.Minute,
}

// MaxAttempts is the number of failures that flip a row from "retry"
// to "audit-failed". Three retries (after the initial attempt) lines
// up with the three backoff slots — 1m + 5m + 30m ≈ 36 minutes total
// before an alert is permanently dropped. This matches the operator's
// mental model: "I will be paged within an hour of a serious event".
const MaxAttempts = 3

// Queue is the outbound alert retry queue. One Queue per process.
// Safe for concurrent use; the SQLite driver handles its own
// connection pool and WAL contention.
type Queue struct {
	db     *sql.DB
	client *FeishuClient
	tb     *TokenBucket
	// dashboardBase is the URL prefix used to build the "jump URL"
	// field in the card. Pulled from config in main.go; defaults to
	// http://127.0.0.1:19999 so dev-mode works without a flag.
	dashboardBase string
	log           *log.Logger

	// pollInterval is the retry loop tick. Defaults to 30s; tests
	// may shorten it.
	pollInterval time.Duration

	stopCh    chan struct{}
	doneCh    chan struct{}
	startedMu sync.Mutex
	started   bool

	mu     sync.Mutex
	closed bool
}

// QueueConfig groups the bootstrap dependencies so the constructor
// signature does not grow as we add knobs.
type QueueConfig struct {
	DBPath        string // path to alert_queue.db (caller creates parent dir)
	Client        *FeishuClient
	TokenBucket   *TokenBucket
	DashboardBase string
	PollInterval  time.Duration
	Logger        *log.Logger
}

// NewQueue opens (or creates) the queue database. Caller must call
// Close() on shutdown. The schema is created if missing.
func NewQueue(c QueueConfig) (*Queue, error) {
	if c.DBPath == "" {
		return nil, errors.New("alert queue: DBPath required")
	}
	if c.Client == nil {
		return nil, errors.New("alert queue: Client required")
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 30 * time.Second
	}
	if c.Logger == nil {
		c.Logger = log.Default()
	}
	if c.DashboardBase == "" {
		c.DashboardBase = "http://127.0.0.1:19999"
	}
	// Open with WAL + a 5s busy timeout. WAL lets the detect
	// goroutine's Enqueue() writes not block the retry loop's
	// read-update transactions; the busy timeout papers over the
	// rare case of both hitting the same row.
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)", c.DBPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("alert queue: open: %w", err)
	}
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("alert queue: ping: %w", err)
	}
	if err := createSchema(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Queue{
		db:            db,
		client:        c.Client,
		tb:            c.TokenBucket,
		dashboardBase: c.DashboardBase,
		log:           c.Logger,
		pollInterval:  c.PollInterval,
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}, nil
}

func createSchema(db *sql.DB) error {
	// attempt: 0 = fresh (initial Send will happen on the next
	// poll), 1..3 = retry index. The row is removed when
	// attempt >= MaxAttempts and the audit has been written.
	// We keep the alert_idem column for human-readable audit lines
	// even though payload_json also contains it.
	stmt := `CREATE TABLE IF NOT EXISTS alert_queue (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		alert_idem TEXT NOT NULL,
		axis TEXT NOT NULL,
		subject TEXT NOT NULL,
		severity TEXT NOT NULL,
		payload_json BLOB NOT NULL,
		attempt INTEGER NOT NULL DEFAULT 0,
		next_attempt_ms INTEGER NOT NULL,
		last_error TEXT NOT NULL DEFAULT '',
		created_ms INTEGER NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_queue_due ON alert_queue(next_attempt_ms);`
	if _, err := db.Exec(stmt); err != nil {
		return fmt.Errorf("alert queue: schema: %w", err)
	}
	return nil
}

// Enqueue stores the alert's Feishu card body for delivery. The
// initial attempt is scheduled immediately (next_attempt_ms = now)
// so the first try happens on the very next poll tick.
func (q *Queue) Enqueue(a detect.Alert) error {
	if q == nil {
		return errors.New("nil queue")
	}
	payload := BuildCard(a, q.dashboardBase)
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("enqueue marshal: %w", err)
	}
	now := time.Now().UnixMilli()
	_, err = q.db.Exec(
		`INSERT INTO alert_queue(alert_idem, axis, subject, severity, payload_json, attempt, next_attempt_ms, created_ms) VALUES (?, ?, ?, ?, ?, 0, ?, ?)`,
		a.IdemKey, a.Axis, a.Subject, a.Severity, body, now, now,
	)
	if err != nil {
		return fmt.Errorf("enqueue insert: %w", err)
	}
	// T18 — additive slog-JSON audit row for the dashboard. Mirrors
	// the enqueue attempt at the queue level (FeishuSink already
	// writes a row for the same call) so a `?actor=alert-queue`
	// query returns both the sink-side enqueue and the queue-side
	// insert with attempt=0.
	audit.Audit("alert-queue", "alert.enqueue", a.IdemKey, "ok", map[string]any{
		"axis":     a.Axis,
		"severity": a.Severity,
		"subject":  a.Subject,
		"attempt":  0,
	})
	return nil
}

// row is the in-memory shape of an alert_queue row. payload is the
// raw JSON body that BuildCard produced; we POST it as-is on retry
// so a flapping detector does not see different cards.
type row struct {
	id            int64
	alertIdem     string
	axis          string
	subject       string
	severity      string
	payload       []byte
	attempt       int
	nextAttemptMs int64
}

// pending returns rows whose next_attempt_ms has passed, ordered by
// id so a single tick drains in FIFO order. Cap at 50 to keep the
// loop bounded when the queue is very long (e.g. a 6-hour outage).
func (q *Queue) pending() ([]row, error) {
	now := time.Now().UnixMilli()
	rows, err := q.db.Query(
		`SELECT id, alert_idem, axis, subject, severity, payload_json, attempt, next_attempt_ms FROM alert_queue WHERE next_attempt_ms <= ? ORDER BY id ASC LIMIT 50`,
		now,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.alertIdem, &r.axis, &r.subject, &r.severity, &r.payload, &r.attempt, &r.nextAttemptMs); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// attemptOne tries to POST a single row. Returns true on success
// (caller should delete the row). Returns false on a retryable
// failure (caller schedules the next attempt). On the final failure
// (attempt + 1 == MaxAttempts) it writes the audit line itself.
func (q *Queue) attemptOne(ctx context.Context, r row) (done bool, err error) {
	// Respect the token bucket — if the bucket is empty, defer the
	// attempt by 5s without changing the attempt count, so we don't
	// burn a retry slot just because the local rate limit rejected.
	if q.tb != nil && !q.tb.Allow() {
		delay := int64((5 * time.Second).Milliseconds())
		_, derr := q.db.Exec(`UPDATE alert_queue SET next_attempt_ms = ? WHERE id = ?`, time.Now().UnixMilli()+delay, r.id)
		if derr != nil {
			return false, derr
		}
		return false, fmt.Errorf("token bucket empty; deferred")
	}
	// POST the stored payload verbatim. We use a fresh HTTP request
	// so the existing FeishuClient timeout (5s) bounds the wait.
	// The detect.Alert struct is reconstructed from the row only for
	// logging; the wire body is the prebuilt JSON.
	alert := detect.Alert{
		IdemKey:  r.alertIdem,
		Axis:     r.axis,
		Subject:  r.subject,
		Severity: r.severity,
	}
	if err := q.client.SendRaw(ctx, r.payload); err != nil {
		return q.handleFailure(r, alert, err)
	}
	// Success: delete the row.
	if _, err := q.db.Exec(`DELETE FROM alert_queue WHERE id = ?`, r.id); err != nil {
		q.log.Printf("alert: queue delete failed id=%d err=%v", r.id, err)
	}
	q.log.Printf("alert: delivered idem=%s attempt=%d", r.alertIdem, r.attempt)
	// T18 — additive slog-JSON audit row for the dashboard. Distinct
	// action ("alert.send") from the enqueue row above so the
	// dashboard can split "queued" vs "delivered" counts.
	audit.Audit("alert-queue", "alert.send", r.alertIdem, "ok", map[string]any{
		"axis":     r.axis,
		"severity": r.severity,
		"subject":  r.subject,
		"attempt":  r.attempt,
	})
	return true, nil
}

// handleFailure is invoked when SendRaw returns a non-2xx / network
// error. It increments the attempt count, reschedules the row, and
// (on the last attempt) writes the audit-failed entry and removes
// the row.
func (q *Queue) handleFailure(r row, alert detect.Alert, sendErr error) (bool, error) {
	newAttempt := r.attempt + 1
	if newAttempt >= MaxAttempts {
		// Final failure — write the audit 'alert-failed' entry, then
		// remove the row. The audit line is the operator's only
		// breadcrumb for this lost alert, so we make it explicit.
		fields := map[string]string{
			"idem":      r.alertIdem,
			"axis":      r.axis,
			"subject":   r.subject,
			"severity":  r.severity,
			"attempts":  strconv.Itoa(newAttempt),
			"last_err":  sendErr.Error(),
		}
		writeAudit("data", "alert-failed", fields)
		// T18 — additive slog-JSON audit row for the dashboard. The
		// legacy writeAudit above still goes to logs/audit.log for
		// backwards compatibility (existing grep patterns); the new
		// row here lands in logs/audit-YYYY-MM-DD.log with a
		// canonical "alert.failed" action and structured extras so
		// the dashboard can render "lost alerts" without paging
		// the legacy file.
		audit.Audit("alert-queue", "alert.failed", r.alertIdem, "fail", map[string]any{
			"axis":     r.axis,
			"severity": r.severity,
			"subject":  r.subject,
			"attempts": newAttempt,
			"last_err": sendErr.Error(),
		})
		if _, err := q.db.Exec(`DELETE FROM alert_queue WHERE id = ?`, r.id); err != nil {
			q.log.Printf("alert: final-fail delete error id=%d err=%v", r.id, err)
		}
		q.log.Printf("alert: dropped after %d attempts idem=%s err=%v", newAttempt, r.alertIdem, sendErr)
		return true, sendErr
	}
	// Schedule the next attempt. If we are still inside the
	// BackoffSchedule (attempt 0 → 1m, attempt 1 → 5m, attempt 2
	// → 30m) use the slot; otherwise fall back to 30m so a
	// pathological state cannot loop forever.
	delay := 30 * time.Minute
	if r.attempt < len(BackoffSchedule) {
		delay = BackoffSchedule[r.attempt]
	}
	nextMs := time.Now().Add(delay).UnixMilli()
	if _, err := q.db.Exec(
		`UPDATE alert_queue SET attempt = ?, next_attempt_ms = ?, last_error = ? WHERE id = ?`,
		newAttempt, nextMs, sendErr.Error(), r.id,
	); err != nil {
		q.log.Printf("alert: reschedule error id=%d err=%v", r.id, err)
	}
	q.log.Printf("alert: deferred idem=%s attempt=%d delay=%s err=%v", r.alertIdem, newAttempt, delay, sendErr)
	return false, sendErr
}

// Run is the retry loop. Blocks until Close() is called. Each tick
// pulls up to 50 due rows and attempts them serially — Feishu is the
// downstream, and serial retries keep the failure mode easy to read
// in logs.
func (q *Queue) Run(ctx context.Context) {
	q.startedMu.Lock()
	q.started = true
	q.startedMu.Unlock()
	defer close(q.doneCh)
	ticker := time.NewTicker(q.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-q.stopCh:
			return
		case <-ticker.C:
			q.drain(ctx)
		}
	}
}

func (q *Queue) drain(ctx context.Context) {
	rows, err := q.pending()
	if err != nil {
		q.log.Printf("alert: queue read error: %v", err)
		return
	}
	if len(rows) == 0 {
		return
	}
	q.log.Printf("alert: queue tick attempts=%d", len(rows))
	for _, r := range rows {
		// Each row uses its own short-lived context bounded by the
		// client's 5s timeout. The outer ctx is the run ctx; if it
		// is cancelled, we abort the loop.
		if ctx.Err() != nil {
			return
		}
		_, _ = q.attemptOne(ctx, r)
	}
}

// ProcessOnce runs a single drain cycle and returns the number of
// rows it touched (success + retry + audit-failed). Exposed for
// tests and for an admin "retry now" handler; the long-running
// path stays Run(), which calls ProcessOnce on a ticker.
func (q *Queue) ProcessOnce(ctx context.Context) int {
	rows, err := q.pending()
	if err != nil {
		q.log.Printf("alert: queue read error: %v", err)
		return 0
	}
	if len(rows) == 0 {
		return 0
	}
	q.log.Printf("alert: queue tick attempts=%d", len(rows))
	n := 0
	for _, r := range rows {
		if ctx.Err() != nil {
			return n
		}
		_, _ = q.attemptOne(ctx, r)
		n++
	}
	return n
}

// Close stops the loop and closes the database. Safe to call once.
// If Run() was never invoked (e.g. tests that use ProcessOnce
// directly) the goroutine did not start, so we must NOT block on
// doneCh — that channel is only closed at the end of Run().
func (q *Queue) Close() error {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return nil
	}
	q.closed = true
	q.mu.Unlock()
	close(q.stopCh)
	q.startedMu.Lock()
	started := q.started
	q.startedMu.Unlock()
	if started {
		<-q.doneCh
	}
	if q.db != nil {
		return q.db.Close()
	}
	return nil
}

// SendRaw is a FeishuClient helper that posts a prebuilt JSON body
// without re-deriving the card. The Feishu client interface in
// feishu.go only exposes Send(Alert); SendRaw is the queue's private
// channel that re-uses the same signed request shape.
func (c *FeishuClient) SendRaw(ctx context.Context, body []byte) error {
	if c == nil || c.webhook == "" {
		return fmt.Errorf("feishu: webhook not configured")
	}
	ts := time.Now().Unix()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.webhook, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("feishu: new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	if c.secret != "" {
		req.Header.Set("X-Lark-Signature-Timestamp", fmt.Sprintf("%d", ts))
		req.Header.Set("X-Lark-Signature", sign(ts, c.secret))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("feishu: post: %w", err)
	}
	defer resp.Body.Close()
	// Cap the body read so a 500 with a giant body cannot stall the
	// goroutine. 4 KiB is enough to surface the Feishu error
	// message ("invalid token", "signature mismatch", etc.).
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("feishu: status %d: %s", resp.StatusCode, string(respBody))
	}
	return nil
}

// Ensure data dir exists at the call site — main.go creates "data/".
// The path the queue uses is data/alert_queue.db; we keep the
// helper here so the package owns the layout decision.
func defaultDBPath(dataDir string) string {
	if dataDir == "" {
		return "data/alert_queue.db"
	}
	return filepath.Join(dataDir, "alert_queue.db")
}

// _ = defaultDBPath keeps the symbol referenced even when main.go
// currently constructs the path itself (T11 will move this into
// config). We do not want an unused-import linter firing.
var _ = defaultDBPath
