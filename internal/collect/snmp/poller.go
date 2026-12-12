// Package snmp implements the SNMP v2c collector for the interface /
// physical-channel layer (printers, PDAs, kiosks, network switches).
//
// Scope (T5):
//   - Polls a configured list of targets every DefaultInterval (30s).
//   - Sends a minimal v2c GetRequest over UDP with a small fixed OID
//     table (sysDescr / hrPrinterStatus / ifOperStatus) and records one
//     event per target per tick that returned a parseable value.
//   - Counts consecutive errors per target; on ErrorThreshold the
//     collector flags itself Degraded (see fallback.go) and switches
//     to syslog-only mode so the rest of the platform keeps running.
//   - On recovery (a successful tick) the degraded flag is cleared.
//
// Why a pure-Go v2c subset rather than gosnmp:
//   - go.mod is intentionally minimal (only the sqlite driver). Pulling
//     in github.com/gosnmp/gosnmp would inflate the dependency surface
//     and the binary for a slice whose failure path is what T5 actually
//     tests. The v2c wire format (BER-encoded SEQUENCE { INTEGER version,
//     OCTET STRING community, ... GetRequest-PDU ... }) is small and
//     stable; the helper functions below cover exactly what T5 needs.
//
// Test seam: Config.SendFn lets tests inject deterministic replies
// (success / timeout / garbage) without binding a UDP port.
package snmp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"his-ops-observatory/internal/store"
)

// DefaultInterval is the polling cadence for the SNMP collector.
// 30s is conservative for printer/PDA heartbeats and well under the
// typical syslog retention window so the dashboard's "last seen"
// column never goes blank on a quiet device.
const DefaultInterval = 30 * time.Second

// DefaultUDPDialTimeout caps a single Get/Response exchange. A real
// device that doesn't reply within this window is treated as offline.
const DefaultUDPDialTimeout = 2 * time.Second

// ErrorThreshold is the number of consecutive errors that flips the
// collector into Degraded (syslog-only) mode. Three misses at 30s tick
// = ~90s of unexplained silence, which is a reasonable trigger.
const ErrorThreshold = 3

// recoveryThreshold is the number of consecutive successes required
// to exit Degraded. Symmetric with ErrorThreshold so a single lucky
// tick doesn't declare the network healthy.
const recoveryThreshold = 2

// Config is the minimal slice needed to run the SNMP collector.
// Full config lives in internal/config; this struct keeps the
// collector decoupled from the global env reader.
type Config struct {
	Community string        // v2c community; empty disables collector
	Targets   []string      // host:port list; empty disables collector
	Interval  time.Duration // poll interval; default 30s
	MachineID string        // injected into every Event
	OIDs      []string      // OIDs to query per tick (1.3.6.1.2.1.1.1.0, ...)

	// SendFn is a test seam. When non-nil, it is called instead of
	// the real UDP exchange. Production callers leave it nil.
	SendFn func(ctx context.Context, target, community, oid string) (string, error)
}

// DefaultOIDs is the small, fixed OID table used for printer / PDA /
// kiosk heartbeats. The values are illustrative — a real deployment
// would replace them via Config.OIDs.
var DefaultOIDs = []string{
	"1.3.6.1.2.1.1.1.0",         // sysDescr.0
	"1.3.6.1.2.1.25.3.5.1.2.1", // hrPrinterStatus.1 (printer-specific)
	"1.3.6.1.2.1.2.2.1.8.1",     // ifOperStatus.1 (interface up/down)
}

// Collector is the polling goroutine's handle.
type Collector struct {
	cfg Config
	st  *store.Store
	log *slog.Logger

	seq atomic.Int64

	// Degraded is the syslog-only flag. Once true, the collector
	// stops sending SNMP requests and emits a "snmp-degraded" audit
	// entry; on recovery it emits "snmp-recovered".
	Degraded atomic.Bool

	// errCount / okCount track consecutive error/success runs. They
	// drive the state transitions in tick().
	errCount atomic.Int64
	okCount  atomic.Int64

	// audit is the AuditWriter seam. Production wires this to a
	// real audit log (T20+); tests inject a buffer.
	audit AuditWriter

	// auditOnce ensures the "snmp-degraded" entry is written at
	// most once per degraded episode, not every tick.
	auditOnce sync.Once

	closeMu sync.Mutex
	closed  bool
}

// AuditWriter is the minimal seam for emitting audit entries. The
// concrete implementation lives in internal/audit (filled by T20);
// for T5 we use the in-process fileAuditWriter.
type AuditWriter interface {
	Write(kind string, fields map[string]string) error
}

// New builds a Collector. Store and audit must be non-nil.
func New(cfg Config, st *store.Store, log *slog.Logger, audit AuditWriter) *Collector {
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultInterval
	}
	if len(cfg.OIDs) == 0 {
		cfg.OIDs = DefaultOIDs
	}
	if log == nil {
		log = slog.Default()
	}
	if audit == nil {
		// defaultAuditPath is "logs/audit.log" relative to the
		// binary's CWD; created lazily on first write.
		audit = &fileAuditWriter{path: "logs/audit.log"}
	}
	return &Collector{cfg: cfg, st: st, log: log, audit: audit}
}

// Run blocks until ctx is cancelled, polling on cfg.Interval.
// Returns nil on graceful cancel.
func (c *Collector) Run(ctx context.Context) error {
	if c.cfg.Community == "" || len(c.cfg.Targets) == 0 {
		c.log.Info("snmp collector disabled",
			slog.Bool("has_community", c.cfg.Community != ""),
			slog.Int("target_count", len(c.cfg.Targets)),
		)
		<-ctx.Done()
		return nil
	}
	c.log.Info("snmp collector starting",
		slog.Int("target_count", len(c.cfg.Targets)),
		slog.Duration("interval", c.cfg.Interval),
		slog.Int("oid_count", len(c.cfg.OIDs)),
	)
	// Tick once immediately so degradation is detected within 30s of
	// boot, not 90s.
	c.tickAll(ctx)

	t := time.NewTicker(c.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			c.log.Info("snmp collector stopping", slog.String("reason", ctx.Err().Error()))
			return nil
		case <-t.C:
			c.tickAll(ctx)
		}
	}
}

// tickAll runs one poll across every target. The degradation decision
// is a function of the per-target error counts; we take the worst.
func (c *Collector) tickAll(ctx context.Context) {
	if c.Degraded.Load() {
		// In syslog-only mode we still probe one target to see if
		// the network is back; if SendFn is wired, we still emit
		// a heartbeat event with biz_type=heartbeat so the
		// dashboard's "last seen" doesn't freeze.
		c.probeRecovery(ctx)
		return
	}
	worstOK := true
	for _, target := range c.cfg.Targets {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if !c.tick(ctx, target) {
			worstOK = false
		}
	}
	if worstOK {
		c.bumpOK()
	} else {
		c.bumpErr()
	}
	c.maybeTransition()
}

// tick probes one target with one OID. Returns true on success.
// Errors are logged, not returned, so a single bad target doesn't
// tear down the rest of the poll.
func (c *Collector) tick(ctx context.Context, target string) bool {
	oid := c.cfg.OIDs[0]
	var (
		val string
		err error
	)
	if c.cfg.SendFn != nil {
		val, err = c.cfg.SendFn(ctx, target, c.cfg.Community, oid)
	} else {
		val, err = snmpGet(ctx, target, c.cfg.Community, oid)
	}
	if err != nil {
		c.log.Warn("snmp get failed",
			slog.String("target", target),
			slog.String("err", err.Error()),
		)
		return false
	}
	now := time.Now().UnixMilli()
	seq := c.seq.Add(1)
	ev := store.Event{
		Source:    "snmp",
		BizType:   "heartbeat",
		DeviceID:  deviceIDFromTarget(target),
		TsMs:      now,
		Seq:       seq,
		MachineID: c.cfg.MachineID,
		Raw:       fmt.Sprintf("snmp %s %s=%s", target, oid, val),
	}
	inserted, err := c.st.Insert(ctx, ev)
	if err != nil {
		c.log.Warn("snmp store insert failed",
			slog.String("target", target),
			slog.String("err", err.Error()),
		)
		return false
	}
	if !inserted {
		c.log.Debug("snmp duplicate tick dropped",
			slog.String("target", target),
			slog.Int64("ts_ms", now),
		)
	}
	c.log.Info("snmp event ingested",
		slog.String("target", target),
		slog.String("oid", oid),
		slog.Int64("ts_ms", now),
	)
	return true
}

// probeRecovery is the degraded-mode heartbeat. It picks the first
// target, attempts one real or fake Get, and on success contributes
// to okCount. When okCount reaches recoveryThreshold, the collector
// exits Degraded and resumes normal polling.
func (c *Collector) probeRecovery(ctx context.Context) {
	if len(c.cfg.Targets) == 0 {
		return
	}
	target := c.cfg.Targets[0]
	if c.tick(ctx, target) {
		c.bumpOK()
		c.maybeTransition()
	}
}

// bumpErr increments the per-collector error counter.
func (c *Collector) bumpErr() {
	c.errCount.Add(1)
	c.okCount.Store(0)
}

// bumpOK increments the per-collector success counter.
func (c *Collector) bumpOK() {
	c.okCount.Add(1)
	c.errCount.Store(0)
}

// maybeTransition flips Degraded on/off and emits the audit entry.
// Called once per tick after the counter is updated.
func (c *Collector) maybeTransition() {
	if !c.Degraded.Load() {
		if c.errCount.Load() >= ErrorThreshold {
			c.Degraded.Store(true)
			// Reset the once so a re-degrade after a brief recovery
			// re-emits the audit entry.
			c.auditOnce = sync.Once{}
			reason := fmt.Sprintf("consecutive_errors=%d", c.errCount.Load())
			c.auditOnce.Do(func() {
				if err := c.audit.Write("snmp-degraded", map[string]string{
					"reason": reason,
					"mode":   "syslog-only",
				}); err != nil {
					c.log.Warn("audit write failed",
						slog.String("kind", "snmp-degraded"),
						slog.String("err", err.Error()),
					)
				}
			})
			c.log.Warn("snmp collector degraded; switching to syslog-only",
				slog.String("reason", reason),
			)
		}
		return
	}
	// Degraded → check recovery
	if c.okCount.Load() >= recoveryThreshold {
		c.Degraded.Store(false)
		c.auditOnce = sync.Once{}
		if err := c.audit.Write("snmp-recovered", map[string]string{
			"consecutive_ok": strconv.FormatInt(c.okCount.Load(), 10),
			"mode":           "snmp-active",
		}); err != nil {
			c.log.Warn("audit write failed",
				slog.String("kind", "snmp-recovered"),
				slog.String("err", err.Error()),
			)
		}
		c.log.Info("snmp collector recovered; resuming active polling",
			slog.Int64("consecutive_ok", c.okCount.Load()),
		)
	}
}

// Close stops the collector. The Run loop exits on ctx cancel.
func (c *Collector) Close() error {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	c.closed = true
	return nil
}

// deviceIDFromTarget maps a "host:port" string to a stable device id.
// The port is included so two collectors on the same host don't
// collide. Examples:
//   "192.168.1.10:161" → "snmp-192.168.1.10-161"
//   "switch-a:161"     → "snmp-switch-a-161"
func deviceIDFromTarget(target string) string {
	host, port, err := net.SplitHostPort(target)
	if err != nil {
		// not in host:port form; treat the whole string as the id
		return "snmp-" + target
	}
	return "snmp-" + host + "-" + port
}

// snmpGet performs a single v2c GetRequest via UDP and returns the
// value of the first varbind as a printable string. This is a
// minimal subset: it does not parse complex BER types beyond the
// common Integer/OctetString cases; anything else is surfaced as
// the BER tag so the operator can see the device is alive even if
// the value isn't fully decoded.
//
// The function is intentionally short: real deployments wire the
// full gosnmp library; T5 only needs the happy / fail paths to
// drive the degradation state machine.
func snmpGet(ctx context.Context, target, community, oid string) (string, error) {
	if community == "" {
		return "", errors.New("snmp: empty community")
	}
	if target == "" {
		return "", errors.New("snmp: empty target")
	}
	// 1. encode the request PDU
	reqID := nextRequestID()
	pkt, err := encodeV2cGet(community, oid, reqID)
	if err != nil {
		return "", fmt.Errorf("snmp: encode: %w", err)
	}
	// 2. dial with the ctx-aware timeout
	dctx, cancel := context.WithTimeout(ctx, DefaultUDPDialTimeout)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(dctx, "udp", target)
	if err != nil {
		return "", fmt.Errorf("snmp: dial %s: %w", target, err)
	}
	defer conn.Close()
	// 3. write
	if err := conn.SetDeadline(time.Now().Add(DefaultUDPDialTimeout)); err != nil {
		return "", fmt.Errorf("snmp: set deadline: %w", err)
	}
	if _, err := conn.Write(pkt); err != nil {
		return "", fmt.Errorf("snmp: write: %w", err)
	}
	// 4. read one datagram
	buf := make([]byte, 1500)
	n, err := conn.Read(buf)
	if err != nil {
		return "", fmt.Errorf("snmp: read: %w", err)
	}
	// 5. parse first varbind
	val, err := decodeV2cResponse(buf[:n], community)
	if err != nil {
		return "", fmt.Errorf("snmp: decode: %w", err)
	}
	return val, nil
}

var reqIDCounter atomic.Uint32

// nextRequestID is a monotonic per-process request id. SNMP v2c
// uses this to correlate request/response pairs.
func nextRequestID() uint32 {
	return reqIDCounter.Add(1)
}

// encodeV2cGet builds a minimal SNMPv2c GetRequest PDU for one OID.
// Layout (BER):
//
//   SEQUENCE {
//     INTEGER   1        -- version: 1 == v2c
//     OCTET STRING <community>
//     GetRequest-PDU {
//       INTEGER   <req-id>
//       INTEGER   0        -- error-status
//       INTEGER   0        -- error-index
//       SEQUENCE { OID <oid> NULL }
//     }
//   }
//
// Returns the byte slice to ship over UDP. The encoder is recursive
// and self-contained (no external ASN.1 dependency).
func encodeV2cGet(community, oid string, reqID uint32) ([]byte, error) {
	// Inner-most leaf: varbind SEQUENCE { OID, NULL }
	oidBytes, err := encodeOIDValue(oid)
	if err != nil {
		return nil, err
	}
	varbind := encodeTLV(0x30, concat(oidBytes, encodeTLV(0x05, nil)))
	// GetRequest-PDU context tag 0xa0:
	pdu := encodeTLV(0xa0, concat(
		encodeInteger(reqID),
		encodeInteger(0), // error-status
		encodeInteger(0), // error-index
		varbind,
	))
	// Outer SEQUENCE
	body := concat(encodeInteger(1), encodeOctetString([]byte(community)), pdu)
	return encodeTLV(0x30, body), nil
}

// concat glues N byte slices into one. Pulled out so encodeV2cGet
// reads top-down without nested append gymnastics.
func concat(parts ...[]byte) []byte {
	total := 0
	for _, p := range parts {
		total += len(p)
	}
	out := make([]byte, 0, total)
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// decodeV2cResponse extracts the value of the first varbind from a
// GetResponse PDU. The full BER walk is intentionally minimal: it
// only handles Integer (0x02) and OctetString (0x04) values, which
// covers sysDescr and ifOperStatus. Anything else is returned as
// the BER tag (e.g. "Tag(0x42)") so the operator can see the
// device is alive even if the value isn't fully decoded.
func decodeV2cResponse(pkt []byte, community string) (string, error) {
	d := newBerDecoder(pkt)
	// Outer SEQUENCE
	tag, body, ok := d.readTLV()
	if !ok {
		return "", errors.New("snmp: response truncated")
	}
	if tag != 0x30 {
		return "", fmt.Errorf("snmp: response missing outer SEQUENCE (tag 0x%02x)", tag)
	}
	d = newBerDecoder(body)
	// INTEGER version
	tag, body, ok = d.readTLV()
	if !ok || tag != 0x02 {
		return "", errors.New("snmp: response missing version INTEGER")
	}
	_ = body
	// OCTET STRING community
	tag, body, ok = d.readTLV()
	if !ok || tag != 0x04 {
		return "", errors.New("snmp: response missing community OCTET STRING")
	}
	if string(body) != community {
		return "", fmt.Errorf("snmp: response community mismatch: got %q", body)
	}
	// GetResponse-PDU: context tag 0xa1
	tag, body, ok = d.readTLV()
	if !ok || tag != 0xa1 {
		return "", errors.New("snmp: response missing GetResponse-PDU")
	}
	d = newBerDecoder(body)
	// request-id, error-status, error-index (3 INTEGERs)
	if tag, body, ok = d.readTLV(); !ok || tag != 0x02 {
		return "", errors.New("snmp: response missing request-id")
	}
	_ = body
	if tag, body, ok = d.readTLV(); !ok || tag != 0x02 {
		return "", errors.New("snmp: response missing error-status")
	}
	errStatus := decodeInteger(body)
	if errStatus != 0 {
		return "", fmt.Errorf("snmp: response error-status=%d", errStatus)
	}
	if tag, body, ok = d.readTLV(); !ok || tag != 0x02 {
		return "", errors.New("snmp: response missing error-index")
	}
	_ = body
	// varbind SEQUENCE
	tag, body, ok = d.readTLV()
	if !ok || tag != 0x30 {
		return "", errors.New("snmp: response missing varbind SEQUENCE")
	}
	d = newBerDecoder(body)
	// OID
	tag, body, ok = d.readTLV()
	if !ok || tag != 0x06 {
		return "", errors.New("snmp: response missing OID")
	}
	_ = body
	// value
	tag, body, ok = d.readTLV()
	if !ok {
		return "", errors.New("snmp: response missing value")
	}
	switch tag {
	case 0x02:
		return strconv.FormatInt(decodeInteger(body), 10), nil
	case 0x04:
		return string(body), nil
	default:
		return fmt.Sprintf("Tag(0x%02x)", tag), nil
	}
}

// ---- BER primitive helpers -------------------------------------------
//
// encodeTLV writes a tag/length/value triple. The length uses short
// form when ≤127 bytes and long form otherwise. Body is the
// already-encoded payload, so the caller builds leaf-to-root.

func encodeTLV(tag byte, body []byte) []byte {
	length := len(body)
	var hdr []byte
	if length <= 0x7f {
		hdr = []byte{tag, byte(length)}
	} else {
		// long form: 0x80|n, then n big-endian length octets
		lb := make([]byte, 0, 4)
		v := length
		for v > 0 {
			lb = append([]byte{byte(v & 0xff)}, lb...)
			v >>= 8
		}
		hdr = []byte{tag, 0x80 | byte(len(lb))}
		hdr = append(hdr, lb...)
	}
	out := make([]byte, 0, len(hdr)+length)
	out = append(out, hdr...)
	out = append(out, body...)
	return out
}

func encodeInteger(v uint32) []byte {
	if v == 0 {
		return encodeTLV(0x02, []byte{0x00})
	}
	raw := make([]byte, 0, 4)
	x := v
	for x > 0 {
		raw = append([]byte{byte(x & 0xff)}, raw...)
		x >>= 8
	}
	if raw[0]&0x80 != 0 {
		raw = append([]byte{0x00}, raw...)
	}
	return encodeTLV(0x02, raw)
}

func encodeOctetString(b []byte) []byte {
	return encodeTLV(0x04, b)
}

func encodeOIDValue(oid string) ([]byte, error) {
	parts := strings.Split(oid, ".")
	if len(parts) < 2 {
		return nil, fmt.Errorf("snmp: invalid OID %q", oid)
	}
	first, err := strconv.Atoi(parts[0])
	if err != nil {
		return nil, fmt.Errorf("snmp: OID first component: %w", err)
	}
	second, err := strconv.Atoi(parts[1])
	if err != nil {
		return nil, fmt.Errorf("snmp: OID second component: %w", err)
	}
	out := []byte{byte(40*first + second)}
	for _, p := range parts[2:] {
		v, err := strconv.Atoi(p)
		if err != nil {
			return nil, fmt.Errorf("snmp: OID component: %w", err)
		}
		if v == 0 {
			out = append(out, 0x00)
			continue
		}
		var enc []byte
		for v > 0 {
			enc = append([]byte{byte(v & 0x7f)}, enc...)
			v >>= 7
		}
		for i := 0; i < len(enc)-1; i++ {
			enc[i] |= 0x80
		}
		out = append(out, enc...)
	}
	return encodeTLV(0x06, out), nil
}

// decodeInteger reads a big-endian signed integer from a BER INTEGER
// body (no tag, no length). The body may be empty.
func decodeInteger(body []byte) int64 {
	if len(body) == 0 {
		return 0
	}
	var v int64
	for _, b := range body {
		v = (v << 8) | int64(b)
	}
	// sign-extend if high bit of first byte is set
	if body[0]&0x80 != 0 {
		v |= -1 << (8 * len(body))
	}
	return v
}

// berDecoder is a minimal BER walker. readTLV returns (tag, body, ok);
// it does not recurse — callers are responsible for descending into
// constructed values.
type berDecoder struct {
	buf []byte
	pos int
}

func newBerDecoder(b []byte) *berDecoder { return &berDecoder{buf: b} }

func (d *berDecoder) readTLV() (tag byte, body []byte, ok bool) {
	if d.pos >= len(d.buf) {
		return 0, nil, false
	}
	tag = d.buf[d.pos]
	d.pos++
	if d.pos >= len(d.buf) {
		return 0, nil, false
	}
	lb := d.buf[d.pos]
	d.pos++
	var length int
	if lb&0x80 == 0 {
		length = int(lb)
	} else {
		n := int(lb &^ 0x80)
		if d.pos+n > len(d.buf) {
			return 0, nil, false
		}
		length = 0
		for i := 0; i < n; i++ {
			length = (length << 8) | int(d.buf[d.pos])
			d.pos++
		}
	}
	if d.pos+length > len(d.buf) {
		return 0, nil, false
	}
	body = d.buf[d.pos : d.pos+length]
	d.pos += length
	return tag, body, true
}
