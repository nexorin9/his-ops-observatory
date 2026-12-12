// Package ticket — http.go: HTTP handlers for the ticket pool.
//
// Mounted by cmd/hisops/main.go:
//
//	GET    /api/tickets                  — list tickets (optional ?state=)
//	GET    /api/tickets/{id}             — ticket detail + audit trail
//	POST   /api/tickets/{id}/transition  — apply a state move
//	POST   /api/tickets                  — create a manual ticket
//
// All handlers are transport-agnostic w.r.t. auth: the actor
// identity is read from X-Ops-Actor (browser client) or falls back
// to "system" when missing. Audit rows are emitted through the
// injected audit.Writer so the on-disk log is a single, sorted JSON
// stream (see internal/audit).
package ticket

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"his-ops-observatory/internal/audit"
)

// HTTPHandler bundles the store + audit writer so the cmd layer
// only needs a single struct to mount. The audit writer is optional;
// when nil the handler still records state changes in the DB but
// does not append to logs/audit.log.
type HTTPHandler struct {
	Store  *Store
	Audit  *audit.Writer
}

// NewHTTPHandler builds a handler bundle. audit may be nil.
func NewHTTPHandler(st *Store, a *audit.Writer) *HTTPHandler {
	return &HTTPHandler{Store: st, Audit: a}
}

// Routes returns an http.Handler with the four endpoints wired.
// The /api/tickets prefix is honored by ServeHTTP; cmd/hisops wraps
// this with the global mux.
func (h *HTTPHandler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/tickets", h.dispatchRoot)
	mux.HandleFunc("/api/tickets/", h.dispatchSub)
	return mux
}

func (h *HTTPHandler) dispatchRoot(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.list(w, r)
	case http.MethodPost:
		h.create(w, r)
	default:
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (h *HTTPHandler) dispatchSub(w http.ResponseWriter, r *http.Request) {
	// Path after /api/tickets/. We accept:
	//   /{id}                  -> GET detail
	//   /{id}/transition       -> POST transition
	rest := strings.TrimPrefix(r.URL.Path, "/api/tickets/")
	if rest == "" {
		http.NotFound(w, r)
		return
	}
	parts := strings.SplitN(rest, "/", 2)
	id := parts[0]
	hasSuffix := len(parts) == 2 && parts[1] != ""
	if hasSuffix {
		if parts[1] == "transition" && r.Method == http.MethodPost {
			h.transition(w, r, id)
			return
		}
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if r.Method == http.MethodGet {
		h.detail(w, r, id)
		return
	}
	w.Header().Set("Allow", "GET")
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
}

type listResponse struct {
	Tickets []Ticket `json:"tickets"`
	Count   int      `json:"count"`
}

func (h *HTTPHandler) list(w http.ResponseWriter, r *http.Request) {
	state := strings.TrimSpace(r.URL.Query().Get("state"))
	if state != "" && !State(state).IsValid() {
		writeError(w, http.StatusBadRequest, "unknown state: "+state)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	ts, err := h.Store.List(ctx, state, 200)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "list failed: "+err.Error())
		return
	}
	if ts == nil {
		ts = []Ticket{}
	}
	writeJSON(w, http.StatusOK, listResponse{Tickets: ts, Count: len(ts)})
}

type detailResponse struct {
	Ticket Ticket  `json:"ticket"`
	Events []Event `json:"events"`
}

func (h *HTTPHandler) detail(w http.ResponseWriter, r *http.Request, id string) {
	if id == "" {
		writeError(w, http.StatusBadRequest, "id is required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	t, err := h.Store.Get(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "ticket not found: "+id)
			return
		}
		writeError(w, http.StatusInternalServerError, "get failed: "+err.Error())
		return
	}
	evs, err := h.Store.Events(ctx, id, 200)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "events failed: "+err.Error())
		return
	}
	if evs == nil {
		evs = []Event{}
	}
	writeJSON(w, http.StatusOK, detailResponse{Ticket: t, Events: evs})
}

type createRequest struct {
	ID          string   `json:"id"`
	Title       string   `json:"title"`
	Description string   `json:"description"`
	Subject     string   `json:"subject"`
	Axis        string   `json:"axis"`
	Severity    string   `json:"severity"`
	Priority    Priority `json:"priority"`
	Source      string   `json:"source"`
	AlertRef    string   `json:"alert_ref"`
	MachineID   string   `json:"machine_id"`
}

func (h *HTTPHandler) create(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if req.ID == "" {
		req.ID = "T-" + time.Now().UTC().Format("20060102-150405")
	}
	if req.Subject == "" {
		writeError(w, http.StatusBadRequest, "subject is required")
		return
	}
	if req.Source == "" {
		req.Source = "manual"
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	t, err := h.Store.Create(ctx, Ticket{
		ID:          req.ID,
		Title:       req.Title,
		Description: req.Description,
		Subject:     req.Subject,
		Axis:        req.Axis,
		Severity:    req.Severity,
		Priority:    req.Priority,
		Source:      req.Source,
		AlertRef:    req.AlertRef,
		MachineID:   req.MachineID,
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "create failed: "+err.Error())
		return
	}
	if h.Audit != nil {
		_ = h.Audit.Write(audit.Entry{
			Kind:      audit.KindTicketCreate,
			Actor:     actorOf(r),
			Action:    "create",
			TicketID:  t.ID,
			From:      "",
			To:        string(t.State),
			Reason:    req.Title,
			MachineID: t.MachineID,
			Priority:  string(t.Priority),
			Severity:  t.Severity,
		})
	}
	// T18 — additive slog-JSON audit row for the dashboard. Best-effort
	// (no-op if Init was not called) so a misconfigured dev still serves
	// ticket traffic. Tags carry the same context the legacy
	// Audit.Write carries so a `?action=ticket.create` query returns
	// the just-created ticket with the right machine_id.
	audit.Audit("ticket-api", "ticket.create", t.ID, "ok", map[string]any{
		"machine_id": t.MachineID,
		"priority":   string(t.Priority),
		"severity":   t.Severity,
		"reason":     req.Title,
		"actor":      actorOf(r),
	})
	writeJSON(w, http.StatusCreated, t)
}

type transitionRequest struct {
	To       State  `json:"to"`
	Confirm  bool   `json:"confirm"`
	Reason   string `json:"reason"`
	Assignee string `json:"assignee"`
}

func (h *HTTPHandler) transition(w http.ResponseWriter, r *http.Request, id string) {
	if id == "" {
		writeError(w, http.StatusBadRequest, "id is required")
		return
	}
	var req transitionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if !req.To.IsValid() {
		writeError(w, http.StatusBadRequest, "unknown state: "+string(req.To))
		return
	}
	actor := actorOf(r)
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	// Post-hook: if the caller supplied assignee, persist it
	// atomically with the state change. The store's Transition
	// runs the hook only after the state move is committed.
	post := func(t *Ticket) {
		if req.Assignee != "" {
			t.Assignee = req.Assignee
		}
	}
	updated, err := h.Store.Transition(ctx, id, req.To, actor, req.Reason, req.Confirm, post)
	if err != nil {
		switch {
		case errors.Is(err, sql.ErrNoRows):
			writeError(w, http.StatusNotFound, "ticket not found: "+id)
		case errors.Is(err, ErrRequiresConfirm):
			writeError(w, http.StatusUnprocessableEntity,
				"dispatched requires explicit confirm=true (body.confirm)")
		case errors.Is(err, ErrInvalidTransition):
			writeError(w, http.StatusUnprocessableEntity, err.Error())
		case errors.Is(err, ErrUnknownState):
			writeError(w, http.StatusBadRequest, err.Error())
		default:
			writeError(w, http.StatusInternalServerError, "transition failed: "+err.Error())
		}
		return
	}
	if h.Audit != nil {
		_ = h.Audit.Write(audit.Entry{
			Kind:      audit.KindTicketTransition,
			Actor:     actor,
			Action:    "transition",
			TicketID:  updated.ID,
			From:      "", // from state is reconstructable from the latest event; not stored on ticket row
			To:        string(updated.State),
			Reason:    req.Reason,
			MachineID: updated.MachineID,
			Priority:  string(updated.Priority),
			Severity:  updated.Severity,
		})
	}
	// T18 — additive slog-JSON audit row. Same fields as the legacy
	// Audit.Write call above; lives in logs/audit-YYYY-MM-DD.log so
	// the dashboard can `?action=ticket.transition` without paging
	// through the legacy data/audit.log.
	audit.Audit("ticket-api", "ticket.transition", updated.ID, "ok", map[string]any{
		"to":         string(updated.State),
		"reason":     req.Reason,
		"actor":      actor,
		"machine_id": updated.MachineID,
		"priority":   string(updated.Priority),
		"severity":   updated.Severity,
		"confirm":    req.Confirm,
	})
	writeJSON(w, http.StatusOK, updated)
}

// actorOf extracts the operator identity from the request. We accept
// X-Ops-Actor (browser), X-Actor (curl); missing/empty -> "system".
func actorOf(r *http.Request) string {
	for _, h := range []string{"X-Ops-Actor", "X-Actor"} {
		if v := strings.TrimSpace(r.Header.Get(h)); v != "" {
			return sanitizeActor(v)
		}
	}
	return "system"
}

func sanitizeActor(s string) string {
	// keep the audit log JSON-clean
	if len(s) > 64 {
		s = s[:64]
	}
	out := make([]rune, 0, len(s))
	for _, r := range s {
		if r == '"' || r == '\\' || r == '\n' || r == '\r' || r == 0 {
			continue
		}
		out = append(out, r)
	}
	return string(out)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
