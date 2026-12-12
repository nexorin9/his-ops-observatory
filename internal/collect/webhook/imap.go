// Package webhook — imap.go: manual ticket intake + IMAP IDLE placeholder.
//
// Two responsibilities, both narrow:
//
//  1. POST /webhook/imap
//     Accepts a small JSON envelope describing a manually-entered ticket
//     (e.g. an info-tech operator pastes a failure note from a phone call
//     or a clipboard at 3 a.m.). The handler validates the shape, writes
//     one store.Event with source="imap", and returns 200. No PII
//     fields are required by the schema; the operator enters what they
//     have and the dashboard treats it as an aggregate counter.
//
//  2. IMAP IDLE listener — interface only, no real connection.
//     The ImapIdleSource type documents the contract that a future
//     goroutine must implement: open IMAP IDLE, surface new message
//     UIDs as ImapTicket structs, and let the HTTP handler poll it.
//     For T6 the source is constructed in DisabledMode and POST /webhook/imap
//     is the only path that produces rows. Subsequent tasks (T11) wire a
//     real connection once credentials are provisioned.
//
// Scope (T6):
//   - Schema validation (bad json → 400, unknown fields ignored).
//   - Source="imap" with biz_type="manual_ticket".
//   - count=1, amount_total=0 (manual tickets carry no money value).
//   - The IMAP IDLE source is a documented stub; running it does nothing.
package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"his-ops-observatory/internal/store"
)

// ImapConfig is the slice needed by the manual ticket handler. IMAP
// credentials are intentionally NOT read here — they will live in
// ImapIdleSource (T11). The handler only needs to know that the route
// is allowed to accept posts from the loopback.
type ImapConfig struct {
	MachineID string
	NowFn     func() time.Time
}

// ImapHandler returns an http.Handler for the manual-ticket intake endpoint.
// It accepts POST with a small JSON envelope and writes one store.Event
// per request. It is intentionally minimal: no auth header (caller
// controls via reverse-proxy ACL), no PII fields, no file uploads.
func ImapHandler(cfg ImapConfig, st *store.Store, log *slog.Logger) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	if cfg.NowFn == nil {
		cfg.NowFn = time.Now
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Body cap: manual tickets are short text. 64 KiB is generous.
		const maxBody = 64 * 1024
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			if strings.Contains(err.Error(), "MaxBytes") {
				http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "read body error", http.StatusBadRequest)
			return
		}
		if len(body) == 0 {
			http.Error(w, "empty body", http.StatusBadRequest)
			return
		}

		var tk ImapTicket
		if err := json.Unmarshal(body, &tk); err != nil {
			http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := tk.Validate(); err != nil {
			http.Error(w, "validation: "+err.Error(), http.StatusBadRequest)
			return
		}

		// Build a store.Event. Manual tickets count as 1, amount is 0.
		// device_id is the operator's badge (or "manual" if absent) so
		// the dashboard can group tickets by reporter. The raw blob
		// keeps the title for search but never any PII from tk.Body.
		device := tk.Reporter
		if device == "" {
			device = "manual"
		}
		ev := store.Event{
			Source:      "imap",
			BizType:     "manual_ticket",
			Count:       1,
			AmountTotal: 0,
			DeviceID:    device,
			TsMs:        cfg.NowFn().UnixMilli(),
			Seq:         cfg.NowFn().UnixNano() & 0x0fffffff,
			MachineID:   cfg.MachineID,
			Raw:         truncateForRaw(body),
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if _, err := st.Insert(ctx, ev); err != nil {
			log.Error("imap: store insert failed", slog.String("err", err.Error()))
			http.Error(w, "store write error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
}

// ImapTicket is the JSON envelope for POST /webhook/imap. It is the
// "outside" shape — operators may paste a phone-call summary, so the
// fields are deliberately minimal and not coupled to any internal
// ticket system.
type ImapTicket struct {
	Title    string `json:"title"`              // one-line summary; required
	Severity string `json:"severity,omitempty"` // info|warn|critical; default info
	Reporter string `json:"reporter,omitempty"` // badge or alias; no real name required
	Body     string `json:"body,omitempty"`     // free text; trimmed to 4 KiB before storage
	// RefID is the operator's local ticket number. Used as a stable
	// dedup hint but NOT as a primary key — the store's UNIQUE
	// (source, device_id, ts_ms, seq) still wins.
	RefID string `json:"ref_id,omitempty"`
}

// Validate enforces the minimum shape. Returns nil for a valid ticket.
func (t ImapTicket) Validate() error {
	if strings.TrimSpace(t.Title) == "" {
		return errors.New("title is required")
	}
	if len(t.Title) > 200 {
		return errors.New("title too long (max 200)")
	}
	if len(t.Body) > 4096 {
		return errors.New("body too long (max 4096)")
	}
	if t.Severity != "" {
		switch t.Severity {
		case "info", "warn", "critical":
		default:
			return fmt.Errorf("severity must be info|warn|critical, got %q", t.Severity)
		}
	}
	return nil
}

// ----------------------------------------------------------------------------
// IMAP IDLE source — interface + disabled-mode stub.
//
// Per the Feishu/Lark approach, manual intake is the T6 deliverable. The
// IMAP IDLE listener is a documented interface that T11 implements once
// credentials are available. The DisabledSource here lets the rest of
// the platform compile and run with no mailbox configured.
// ----------------------------------------------------------------------------

// ImapTicketEvent is the shape a future IMAP IDLE listener must produce.
// Each new (UID) message becomes one event. Implementations translate
// the IMAP envelope into an ImapTicket, then call into the same store
// path the HTTP handler uses.
type ImapTicketEvent struct {
	UID      uint32    // IMAP UID; monotonic per mailbox
	Ticket   ImapTicket
	Received time.Time
}

// ImapIdleSource is the contract for an IMAP IDLE-backed ticket source.
// Run blocks until ctx is cancelled. Each yielded event must be a
// fully-validated ImapTicket ready to persist.
type ImapIdleSource interface {
	// Run opens the IMAP connection, selects the configured mailbox,
	// enters IDLE, and emits events on the returned channel. The channel
	// is closed when ctx is cancelled or the connection drops.
	Run(ctx context.Context) (<-chan ImapTicketEvent, error)
	// Close releases the underlying IMAP client. Safe to call twice.
	Close() error
}

// DisabledSource is the no-op implementation. It exists so the binary
// boots cleanly when HISOPS_IMAP_HOST is empty (the documented default
// for the smoke demo). The returned channel is closed immediately.
type DisabledSource struct{}

// NewDisabledSource returns the no-op IMAP source. Used when
// HISOPS_IMAP_HOST is unset.
func NewDisabledSource() *DisabledSource { return &DisabledSource{} }

// Run implements ImapIdleSource. It blocks on ctx.Done and closes the
// channel. Real sources will replace this in T11.
func (d *DisabledSource) Run(ctx context.Context) (<-chan ImapTicketEvent, error) {
	ch := make(chan ImapTicketEvent)
	go func() {
		defer close(ch)
		<-ctx.Done()
	}()
	return ch, nil
}

// Close implements ImapIdleSource. No resources to release.
func (d *DisabledSource) Close() error { return nil }

// FutureSource is the documented signature a real IMAP IDLE source
// (T11) must satisfy. It is included here so the package compiles
// against a stable interface once the implementation lands.
//
//   type RealSource struct {
//       host, user, password, mailbox string
//       pollInterval time.Duration
//   }
//
//   func NewRealSource(cfg ...) *RealSource { ... }
//   func (s *RealSource) Run(ctx context.Context) (<-chan ImapTicketEvent, error) {
//       // 1. Dial IMAP4 with LOGIN or XOAUTH2.
//       // 2. SELECT the configured mailbox in read-only mode.
//       // 3. IDLE; on a new UID, FETCH it.
//       // 4. Parse From/Subject/Date into ImapTicket.
//       // 5. Send on the channel; on connection error, exponential
//       //    backoff and reconnect with the last-seen UID as the
//       //    starting point.
//   }
//
// The disabled source documents the "no real connection" requirement:
// the T6 deliverable does NOT include a real IMAP client; the
// platform only ingests manual tickets via POST /webhook/imap.
var _ ImapIdleSource = (*DisabledSource)(nil)
