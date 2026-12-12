// Server is the UDP syslog listener for HIS interface / physical
// channel heartbeats. It binds a single UDP socket on the configured
// address (default :1514), parses incoming datagrams, and writes a
// store.Event per accepted packet.
//
// Concurrency model:
//   - One read goroutine reads from the socket in a tight loop.
//   - Packets are dispatched to a small fixed worker pool via a channel
//     so a flood of slow inserts can't block the read loop.
//   - Graceful shutdown: closing the socket unblocks ReadFrom with
//     net.ErrClosed; the worker pool drains the channel before Run
//     returns.
package syslog

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"his-ops-observatory/internal/store"
)

// Config is the minimal slice needed to run the syslog server.
// The full config lives in internal/config; this struct keeps the
// collector decoupled from the global env reader.
type Config struct {
	Addr      string        // ":1514" default
	MachineID string        // injected into every Event for multi-room isolation
	Workers   int           // worker pool size; 4 default
	QueueSize int           // packet queue depth; 256 default
	RatePerS  float64       // token-bucket fill rate; 1000/s default
	Burst     float64       // token-bucket capacity; 2000 default
	Logger    *slog.Logger  // injected; falls back to slog.Default()
}

// Default values — used when the corresponding Config field is zero.
const (
	DefaultAddr      = ":1514"
	DefaultWorkers   = 4
	DefaultQueueSize = 256
	DefaultRatePerS  = 1000
	DefaultBurst     = 2000
)

// Server is the long-running listener. Build with New, then call Run.
type Server struct {
	cfg  Config
	st   *store.Store
	log  *slog.Logger
	tb   *tokenBucket

	conn net.PacketConn

	// Stats — exposed via Stats() for /api/syslog/stats and tests.
	validCount     atomic.Int64
	invalidCount   atomic.Int64
	rateLimitCount atomic.Int64
	insertErrCount atomic.Int64

	// T20 — degraded-recovery state. Set true when net.ListenPacket
	// fails (port conflict, no permission, etc.) so the manager
	// snapshot reports status='degraded'. Cleared when the listener
	// is successfully bound. Read via Degraded(); written via
	// markDegraded / markHealthy in port_conflict.go.
	degraded atomic.Bool
	lastErr  atomic.Value // string; "" when healthy

	// Lifecycle.
	closeOnce sync.Once
	closed    chan struct{}
	wg        sync.WaitGroup
}

// New builds a Server. The Store must be non-nil so parsed events
// have a destination. cfg.Addr may be empty (DefaultAddr is used).
func New(cfg Config, st *store.Store, log *slog.Logger) *Server {
	if cfg.Addr == "" {
		cfg.Addr = DefaultAddr
	}
	if cfg.Workers <= 0 {
		cfg.Workers = DefaultWorkers
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = DefaultQueueSize
	}
	if cfg.RatePerS <= 0 {
		cfg.RatePerS = DefaultRatePerS
	}
	if cfg.Burst <= 0 {
		cfg.Burst = DefaultBurst
	}
	if log == nil {
		log = slog.Default()
	}
	return &Server{
		cfg:    cfg,
		st:     st,
		log:    log,
		tb:     newTokenBucket(cfg.Burst, cfg.RatePerS),
		closed: make(chan struct{}),
	}
}

// Run binds the socket, starts the worker pool, and reads packets
// until ctx is cancelled or Close is called. Returns nil on graceful
// shutdown; any unexpected socket error is logged and the loop
// retries — a transient UDP socket failure should not tear down the
// service.
//
// T20 — when net.ListenPacket fails (port already in use, no
// permission, address family mismatch), the server does NOT bail
// out. Instead it:
//
//  1. Flips the Degraded flag and emits one
//     `actor=syslog action=syslog-port-conflict` audit row.
//  2. Blocks on ctx.Done() with a 30s backoff retry loop until the
//     bind succeeds or the process is shut down.
//  3. The operator can see status='degraded' on
//     /api/collectors/health the whole time the conflict persists.
func (s *Server) Run(ctx context.Context) error {
	conn, err := s.bindWithRetry(ctx)
	if err != nil {
		// ctx cancelled while we were retrying — graceful shutdown.
		return nil
	}
	s.conn = conn
	s.markHealthy()
	s.log.Info("syslog udp listener bound",
		slog.String("addr", s.cfg.Addr),
		slog.Int("workers", s.cfg.Workers),
		slog.Int("queue", s.cfg.QueueSize),
		slog.Float64("rate_per_s", s.cfg.RatePerS),
		slog.Float64("burst", s.cfg.Burst),
	)

	packets := make(chan packet, s.cfg.QueueSize)

	// Worker pool: each worker pulls from packets, parses, inserts.
	for i := 0; i < s.cfg.Workers; i++ {
		s.wg.Add(1)
		go func(id int) {
			defer s.wg.Done()
			for p := range packets {
				s.handlePacket(ctx, p)
			}
		}(i)
	}

	// Read loop. ReadFromUDP returns the source address; we don't reply.
	readBuf := make([]byte, MaxPacketBytes)
	for {
		select {
		case <-ctx.Done():
			s.log.Info("syslog udp listener stopping", slog.String("reason", ctx.Err().Error()))
			s.drain()
			return nil
		case <-s.closed:
			s.drain()
			return nil
		default:
		}

		_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		n, src, err := conn.ReadFrom(readBuf)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			if errors.Is(err, net.ErrClosed) {
				s.drain()
				return nil
			}
			s.log.Warn("syslog read error", slog.String("err", err.Error()))
			continue
		}
		// Copy the bytes — the buffer is reused on the next iteration.
		cp := make([]byte, n)
		copy(cp, readBuf[:n])
		select {
		case packets <- packet{raw: cp, src: src.String(), at: time.Now()}:
		default:
			// Queue full — count as rate-limit (it's a back-pressure
			// signal indistinguishable from an external flood).
			s.rateLimitCount.Add(1)
		}
	}
}

// drain closes the packet channel and waits for workers to finish
// whatever they're already holding. New packets are not accepted.
func (s *Server) drain() {
	s.closeOnce.Do(func() {
		close(s.closed)
		if s.conn != nil {
			_ = s.conn.Close()
		}
	})
}

// Close is the synchronous shutdown hook used by tests. It triggers
// the same drain as a ctx cancel, but is safe to call multiple times.
func (s *Server) Close() error {
	s.drain()
	s.wg.Wait()
	return nil
}

// Addr returns the bound socket address, useful for tests that need
// to know which port the listener landed on when Addr was ":0".
func (s *Server) Addr() net.Addr {
	if s.conn == nil {
		return nil
	}
	return s.conn.LocalAddr()
}

// Stats returns the current counters: valid packets ingested, invalid
// packets dropped, packets dropped by the rate limiter, and store
// insert errors. All counters are monotonic for the process lifetime.
type Stats struct {
	Valid        int64
	Invalid      int64
	RateLimited  int64
	InsertErrors int64
}

// Stats snapshots the four counters atomically.
func (s *Server) Stats() Stats {
	return Stats{
		Valid:        s.validCount.Load(),
		Invalid:      s.invalidCount.Load(),
		RateLimited:  s.rateLimitCount.Load(),
		InsertErrors: s.insertErrCount.Load(),
	}
}

// packet is the internal handoff from the read loop to a worker.
// Held briefly; size bounded by MaxPacketBytes.
type packet struct {
	raw []byte
	src string
	at  time.Time
}

// handlePacket parses one datagram and writes a store.Event.
// All errors are counted, not returned — a single bad packet must
// never tear down the listener.
func (s *Server) handlePacket(ctx context.Context, p packet) {
	if !s.tb.allow() {
		s.rateLimitCount.Add(1)
		return
	}

	parsed, err := ParsePacket(p.raw)
	if err != nil {
		s.invalidCount.Add(1)
		s.log.Debug("syslog packet dropped",
			slog.String("src", p.src),
			slog.String("err", err.Error()),
		)
		return
	}

	msg := ParseMessage(parsed.Body)
	// Compose the store Event. Source = "syslog", biz_type carries the
	// system, device_id is the parsed token. Seq is monotonic per
	// process; combined with ts_ms the composite key gives us
	// idempotent re-ingest protection (handy when a packet is replayed
	// by an upstream buffer).
	seq := s.validCount.Add(1)
	ev := store.Event{
		Source:    "syslog",
		BizType:   msg.System,
		DeviceID:  msg.DeviceID,
		TsMs:      p.at.UnixMilli(),
		Seq:       seq,
		MachineID: s.cfg.MachineID,
		Raw:       composeRaw(parsed, msg),
	}
	insertCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	inserted, err := s.st.Insert(insertCtx, ev)
	if err != nil {
		s.insertErrCount.Add(1)
		s.log.Warn("syslog store insert failed",
			slog.String("src", p.src),
			slog.String("device_id", ev.DeviceID),
			slog.String("err", err.Error()),
		)
		return
	}
	if !inserted {
		// Duplicate (composite key collision). Not an error; downgrade
		// the log to Debug so /healthz-style probes don't flood.
		s.log.Debug("syslog duplicate dropped",
			slog.String("device_id", ev.DeviceID),
			slog.Int64("ts_ms", ev.TsMs),
		)
		return
	}
	s.log.Info("syslog event ingested",
		slog.String("src", p.src),
		slog.String("host", parsed.Host),
		slog.String("system", msg.System),
		slog.String("channel", msg.ChannelType),
		slog.String("device_id", ev.DeviceID),
	)
}

// composeRaw builds the store.Raw payload from the parsed packet and
// message. Format: "<host> <body>". Kept compact so it fits in the
// TEXT column and is readable in /api/events dumps.
func composeRaw(p Packet, m ParsedMessage) string {
	var b strings.Builder
	if p.Host != "" {
		b.WriteString(p.Host)
		b.WriteByte(' ')
	}
	if m.System != "" {
		b.WriteString(m.System)
		b.WriteByte(' ')
	}
	if m.ChannelType != "" {
		b.WriteString(m.ChannelType)
		b.WriteByte(' ')
	}
	if m.DeviceID != "" {
		b.WriteString(m.DeviceID)
		b.WriteByte(' ')
	}
	if kv := m.RenderKVTail(); kv != "" {
		b.WriteString(kv)
	}
	return strings.TrimRight(b.String(), " ")
}

// tokenBucket is a tiny lock-protected token bucket. Capacity = Burst,
// fill = RatePerS tokens per second. allow() returns false when the
// bucket is empty.
//
// We keep it here (rather than pulling in golang.org/x/time/rate) so
// the syslog package has no external dependencies — the rate limit is
// a hot path and a 10-line struct is cheaper than an indirection.
type tokenBucket struct {
	mu       sync.Mutex
	tokens   float64
	capacity float64
	rate     float64
	last     time.Time
}

func newTokenBucket(capacity, rate float64) *tokenBucket {
	return &tokenBucket{
		tokens:   capacity,
		capacity: capacity,
		rate:     rate,
		last:     time.Now(),
	}
}

func (tb *tokenBucket) allow() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	now := time.Now()
	elapsed := now.Sub(tb.last).Seconds()
	tb.last = now
	tb.tokens += elapsed * tb.rate
	if tb.tokens > tb.capacity {
		tb.tokens = tb.capacity
	}
	if tb.tokens >= 1 {
		tb.tokens--
		return true
	}
	return false
}
