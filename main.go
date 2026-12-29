// adblog is an OpenWrt oriented ADB log collector with a built-in web console.
//
// Zero third-party dependencies: the ADB server protocol is spoken directly over
// TCP, the UI is one embedded HTML file, and configuration lives in adblog.json.
// Every <device, stream> pair owns its own TCP connection, goroutine, backoff
// state and rotating file writer, so one failing stream can never disturb
// another. Web/HTTP handlers only touch in-memory snapshots and never sit on the
// capture data path.
package main

import (
	"bufio"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

//go:embed index.html
var indexHTML []byte

const (
	tsLayout     = "2006-01-02 15:04:05.000"
	fileStamp    = "20060102_150405"
	defaultHTTP  = "127.0.0.1:8088"
	defaultAddr  = "127.0.0.1:5037"
	markerPrefix = "===== "
)

// ---------------------------------------------------------------------------
// configuration (JSON persisted, web editable)
// ---------------------------------------------------------------------------

// StreamConfig is one log stream as stored in adblog.json. Empty / zero
// overrides mean "inherit the global setting" (timeout "0" disables the idle
// check for that stream only).
type StreamConfig struct {
	Name    string `json:"name"`
	Cmd     string `json:"cmd"`
	Timeout string `json:"timeout"`
	// Interval > 0 turns the stream into a periodic snapshot: the command is
	// run again every interval (in seconds) even though it exits on its own.
	// 0 keeps the default behaviour (follow until disconnect, or run once if
	// the command exits).
	Interval Interval `json:"interval"`
	RotateMB int      `json:"rotate_mb"`
	MaxFiles int      `json:"max_files"`
}

// Interval is a repeat interval persisted as seconds (0 = no repeat). The JSON
// decoder tolerates null, a numeric string and Go duration strings ("10s") so
// configs written by earlier versions keep loading.
type Interval time.Duration

func (iv *Interval) UnmarshalJSON(b []byte) error {
	s := strings.TrimSpace(string(b))
	if s == "null" || s == "" {
		*iv = 0
		return nil
	}
	if s[0] == '"' {
		var str string
		if err := json.Unmarshal(b, &str); err != nil {
			return err
		}
		str = strings.TrimSpace(str)
		if str == "" {
			*iv = 0
			return nil
		}
		if n, err := strconv.ParseFloat(str, 64); err == nil {
			if n < 0 {
				return fmt.Errorf("interval must not be negative")
			}
			*iv = Interval(time.Duration(n * float64(time.Second)))
			return nil
		}
		d, err := time.ParseDuration(str)
		if err != nil {
			return fmt.Errorf("bad interval %q", str)
		}
		if d < 0 {
			return fmt.Errorf("interval must not be negative")
		}
		*iv = Interval(d)
		return nil
	}
	n, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return fmt.Errorf("bad interval %q", s)
	}
	if n < 0 {
		return fmt.Errorf("interval must not be negative")
	}
	*iv = Interval(time.Duration(n * float64(time.Second)))
	return nil
}

func (iv Interval) MarshalJSON() ([]byte, error) {
	secs := float64(time.Duration(iv)) / float64(time.Second)
	return strconv.AppendFloat(nil, secs, 'f', -1, 64), nil
}

// Config is the persisted JSON document.
type Config struct {
	Server           string            `json:"server"`
	OutDir           string            `json:"out_dir"` // directory prefix; real dir is <prefix>_<timestamp>
	BufSize          int               `json:"buf_size"`
	RotateMB         int               `json:"rotate_mb"`
	MaxFiles         int               `json:"max_files"`
	Timeout          string            `json:"timeout"`
	Sync             string            `json:"sync"`
	Stats            string            `json:"stats"`
	Progress         string            `json:"progress"`
	UseExec          bool              `json:"use_exec"`
	AutoRestart      bool              `json:"auto_restart"`
	Watch            bool              `json:"watch"`
	HostTS           bool              `json:"host_ts"`
	EventMarkers     bool              `json:"event_markers"`
	AdbPath          string            `json:"adb_path"`
	RestartThreshold int               `json:"restart_threshold"`
	RestartCooldown  string            `json:"restart_cooldown"`
	BackoffMin       string            `json:"backoff_min"`
	BackoffMax       string            `json:"backoff_max"`
	DialTimeout      string            `json:"dial_timeout"`
	ExitTimeout      string            `json:"exit_timeout"`
	HTTP             string            `json:"http"`
	Serials          []string          `json:"serials"`
	Aliases          map[string]string `json:"aliases"`
	Streams          []StreamConfig    `json:"streams"`
}

// defaultOutPrefix is the directory prefix used when none is configured. The
// real directory is always <prefix>_<local YYYYMMDD_HHMMSS>; the timestamp is
// generated automatically and never stored in the config file.
const defaultOutPrefix = "log"

var outStampSuffix = regexp.MustCompile(`_\d{8}_\d{6}$`)

// normalizeOutPrefix turns a user supplied out_dir into a directory prefix. A
// trailing _YYYYMMDD_HHMMSS is stripped, so configs written by older versions
// (which stored the fully resolved name) migrate back to the plain prefix.
func normalizeOutPrefix(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimRight(s, "/\\")
	if s == "" {
		return defaultOutPrefix
	}
	if t := outStampSuffix.ReplaceAllString(s, ""); t != "" {
		s = t
	}
	return s
}

// openwrtPreset is the default stream set for OpenWrt devices. The first two
// follow the log continuously; the rest are one-shot snapshots (they run once
// and the stream is marked done instead of being re-executed).
func openwrtPreset() []StreamConfig {
	return []StreamConfig{
		{Name: "logread", Cmd: "logread -f", Timeout: "60s"},
		{Name: "kmsg", Cmd: "cat /proc/kmsg", Timeout: "0"},
		{Name: "dmesg", Cmd: "dmesg", Timeout: "0"},
		{Name: "meminfo", Cmd: "cat /proc/meminfo", Timeout: "0"},
		{Name: "df", Cmd: "df -Th && mount", Timeout: "0"},
		{Name: "vendor_info", Cmd: "cat /etc/vendor_info", Timeout: "0"},
	}
}

func defaultConfig() *Config {
	return &Config{
		Server:           defaultAddr,
		OutDir:           defaultOutPrefix,
		BufSize:          65536,
		RotateMB:         20,
		MaxFiles:         0,
		Timeout:          "60s",
		Sync:             "20s",
		Stats:            "60s",
		Progress:         "10s",
		UseExec:          true,
		AutoRestart:      false,
		Watch:            true,
		HostTS:           true,
		EventMarkers:     true,
		AdbPath:          "adb",
		RestartThreshold: 3,
		RestartCooldown:  "30s",
		BackoffMin:       "1s",
		BackoffMax:       "10s",
		DialTimeout:      "5s",
		ExitTimeout:      "20s",
		HTTP:             defaultHTTP,
		Serials:          []string{},
		Aliases:          map[string]string{},
		Streams:          openwrtPreset(),
	}
}

func cloneConfig(c *Config) *Config {
	if c == nil {
		return defaultConfig()
	}
	out := *c
	out.Serials = append([]string(nil), c.Serials...)
	out.Aliases = make(map[string]string, len(c.Aliases))
	for k, v := range c.Aliases {
		out.Aliases[k] = v
	}
	out.Streams = append([]StreamConfig(nil), c.Streams...)
	return &out
}

// writeConfigAtomic writes to a temp file in the same directory, fsyncs and
// renames over the target so a power cut never leaves a half written config.
func writeConfigAtomic(path string, c *Config) error {
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".adblog-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return err
	}
	return nil
}

// loadOrCreateConfig reads the JSON config, or creates it with OpenWrt
// defaults when missing.
func loadOrCreateConfig(path string) (*Config, bool, error) {
	if b, err := os.ReadFile(path); err == nil {
		var c Config
		if err := json.Unmarshal(b, &c); err != nil {
			return nil, false, fmt.Errorf("%s: %w", path, err)
		}
		if c.Aliases == nil {
			c.Aliases = map[string]string{}
		}
		if c.Serials == nil {
			c.Serials = []string{}
		}
		// migrate configs written by older versions that stored the fully
		// resolved log_<timestamp> directory name instead of the prefix
		if p := normalizeOutPrefix(c.OutDir); p != c.OutDir {
			c.OutDir = p
			_ = writeConfigAtomic(path, &c)
		}
		return &c, false, nil
	} else if !os.IsNotExist(err) {
		return nil, false, err
	}
	c := defaultConfig()
	if err := writeConfigAtomic(path, c); err != nil {
		return nil, false, err
	}
	return c, true, nil
}

// configStore persists updates and exposes the current immutable snapshot.
type configStore struct {
	path string
	mu   sync.Mutex
	cur  atomic.Pointer[Config]
}

func newConfigStore(path string, c *Config) *configStore {
	s := &configStore{path: path}
	s.cur.Store(c)
	return s
}

func (s *configStore) Current() *Config { return s.cur.Load() }

func (s *configStore) Save(c *Config) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := writeConfigAtomic(s.path, c); err != nil {
		return err
	}
	s.cur.Store(c)
	return nil
}

// ---------------------------------------------------------------------------
// runtime (compiled) configuration
// ---------------------------------------------------------------------------

type resolvedStream struct {
	name        string
	cmd         string
	timeout     time.Duration
	interval    time.Duration // >0: repeat the command every interval
	rotateBytes int64
	maxFiles    int
	key         string // fingerprint; a change restarts only this stream
}

type runtimeConfig struct {
	server           string
	outPrefix        string
	outDir           string
	bufSize          int
	rotateBytes      int64
	maxFiles         int
	timeout          time.Duration
	syncInterval     time.Duration
	statsInterval    time.Duration
	progressInterval time.Duration
	useExec          bool
	autoRestart      bool
	watch            bool
	hostTS           bool
	markers          bool
	adbPath          string
	restartAfter     int
	restartCooldown  time.Duration
	backoffMin       time.Duration
	backoffMax       time.Duration
	dialTimeout      time.Duration
	exitTimeout      time.Duration
	serials          map[string]bool
	aliases          map[string]string
	streams          []*resolvedStream
	streamMap        map[string]*resolvedStream
}

func (rt *runtimeConfig) allowed(serial string) bool {
	if len(rt.serials) == 0 {
		return true
	}
	return rt.serials[serial]
}

func parseDur(s string, def time.Duration) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return def, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("bad duration %q", s)
	}
	if d < 0 {
		return 0, fmt.Errorf("negative duration %q", s)
	}
	return d, nil
}

// compileConfig validates c and builds an immutable runtime snapshot. stamp is
// the local-time suffix used to build <out_dir>_<stamp>; when empty it is
// generated now.
func compileConfig(c *Config, stamp string) (*runtimeConfig, error) {
	if stamp == "" {
		stamp = time.Now().Format(fileStamp)
	}
	rt := &runtimeConfig{
		server: defaultAddr, outDir: "./logs", bufSize: 65536,
		rotateBytes: 20 << 20, maxFiles: 0, adbPath: "adb",
		serials: map[string]bool{}, aliases: map[string]string{},
	}
	if s := strings.TrimSpace(c.Server); s != "" {
		if _, _, err := net.SplitHostPort(s); err != nil {
			return nil, fmt.Errorf("server %q: %v", s, err)
		}
		rt.server = s
	}
	rt.outPrefix = normalizeOutPrefix(c.OutDir)
	rt.outDir = rt.outPrefix + "_" + stamp
	if c.BufSize >= 1024 {
		rt.bufSize = c.BufSize
	}
	if c.RotateMB > 0 {
		rt.rotateBytes = int64(c.RotateMB) << 20
	}
	if c.MaxFiles >= 0 {
		rt.maxFiles = c.MaxFiles
	}
	if s := strings.TrimSpace(c.AdbPath); s != "" {
		rt.adbPath = s
	}
	if c.RestartThreshold > 0 {
		rt.restartAfter = c.RestartThreshold
	} else {
		rt.restartAfter = 3
	}

	var err error
	if rt.timeout, err = parseDur(c.Timeout, 60*time.Second); err != nil {
		return nil, fmt.Errorf("timeout: %v", err)
	}
	if rt.syncInterval, err = parseDur(c.Sync, 20*time.Second); err != nil {
		return nil, fmt.Errorf("sync: %v", err)
	}
	if rt.statsInterval, err = parseDur(c.Stats, 60*time.Second); err != nil {
		return nil, fmt.Errorf("stats: %v", err)
	}
	if rt.progressInterval, err = parseDur(c.Progress, 10*time.Second); err != nil {
		return nil, fmt.Errorf("progress: %v", err)
	}
	if rt.restartCooldown, err = parseDur(c.RestartCooldown, 30*time.Second); err != nil {
		return nil, fmt.Errorf("restart_cooldown: %v", err)
	}
	if rt.backoffMin, err = parseDur(c.BackoffMin, time.Second); err != nil {
		return nil, fmt.Errorf("backoff_min: %v", err)
	}
	if rt.backoffMax, err = parseDur(c.BackoffMax, 10*time.Second); err != nil {
		return nil, fmt.Errorf("backoff_max: %v", err)
	}
	if rt.backoffMin <= 0 {
		rt.backoffMin = time.Second
	}
	if rt.backoffMax < rt.backoffMin {
		rt.backoffMax = rt.backoffMin
	}
	if rt.dialTimeout, err = parseDur(c.DialTimeout, 5*time.Second); err != nil {
		return nil, fmt.Errorf("dial_timeout: %v", err)
	}
	if rt.dialTimeout <= 0 {
		rt.dialTimeout = 5 * time.Second
	}
	if rt.exitTimeout, err = parseDur(c.ExitTimeout, 20*time.Second); err != nil {
		return nil, fmt.Errorf("exit_timeout: %v", err)
	}
	if rt.exitTimeout <= 0 {
		rt.exitTimeout = 20 * time.Second
	}

	rt.useExec = c.UseExec
	rt.autoRestart = c.AutoRestart
	rt.watch = c.Watch
	rt.hostTS = c.HostTS
	rt.markers = c.EventMarkers

	for _, s := range c.Serials {
		if s = strings.TrimSpace(s); s != "" {
			rt.serials[s] = true
		}
	}
	for k, v := range c.Aliases {
		if v = strings.TrimSpace(v); v != "" {
			rt.aliases[k] = v
		}
	}

	// resolve stream names, then build resolved streams with de-duplicated names
	names := make([]string, len(c.Streams))
	for i, sc := range c.Streams {
		n := strings.TrimSpace(sc.Name)
		if n == "" {
			n = deriveName(sc.Cmd)
		}
		names[i] = safeName(n)
	}
	dedupeNames(names)
	rt.streamMap = map[string]*resolvedStream{}
	for i, sc := range c.Streams {
		name := names[i]
		cmd := strings.TrimSpace(sc.Cmd)
		if cmd == "" {
			return nil, fmt.Errorf("stream %q: empty cmd", name)
		}
		timeout := rt.timeout
		if s := strings.TrimSpace(sc.Timeout); s != "" {
			d, err := parseDur(s, rt.timeout)
			if err != nil {
				return nil, fmt.Errorf("stream %q timeout: %v", name, err)
			}
			timeout = d
		}
		interval := time.Duration(sc.Interval)
		if interval < 0 {
			return nil, fmt.Errorf("stream %q interval: must not be negative", name)
		}
		rs := &resolvedStream{
			name: name, cmd: cmd, timeout: timeout, interval: interval,
			rotateBytes: rt.rotateBytes, maxFiles: rt.maxFiles,
		}
		if sc.RotateMB > 0 {
			rs.rotateBytes = int64(sc.RotateMB) << 20
		}
		if sc.MaxFiles > 0 {
			rs.maxFiles = sc.MaxFiles
		}
		rs.key = fmt.Sprintf("%s\x00%s\x00%v\x00%d\x00%s\x00%d",
			name, cmd, rt.useExec, int64(timeout), rt.outDir, int64(interval))
		rt.streams = append(rt.streams, rs)
		rt.streamMap[name] = rs
	}
	return rt, nil
}

// dedupeNames makes repeated names unique without gaps: a, a_2, a_3 ...
func dedupeNames(names []string) {
	used := map[string]bool{}
	for i, base := range names {
		name := base
		for n := 2; used[name]; n++ {
			name = fmt.Sprintf("%s_%d", base, n)
		}
		used[name] = true
		names[i] = name
	}
}

func deriveName(cmd string) string {
	f := strings.Fields(cmd)
	if len(f) == 0 {
		return "stream"
	}
	return filepath.Base(f[0])
}

func safeName(s string) string {
	var b strings.Builder
	for _, c := range s {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '-':
			b.WriteRune(c)
		default:
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" {
		return "_"
	}
	return out
}

// ---------------------------------------------------------------------------
// small helpers
// ---------------------------------------------------------------------------

var (
	logOutMu sync.Mutex
	logOut   io.Writer = os.Stderr
)

func logf(format string, a ...any) {
	line := fmt.Sprintf("%s %s\n", time.Now().Format(tsLayout), fmt.Sprintf(format, a...))
	logOutMu.Lock()
	_, _ = io.WriteString(logOut, line)
	logOutMu.Unlock()
}

func nextBackoff(cur, max time.Duration) time.Duration {
	n := cur * 2
	if n > max {
		n = max
	}
	return n
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func fmtBytes(n uint64) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.2fMB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1fKB", float64(n)/1024)
	default:
		return fmt.Sprintf("%dB", n)
	}
}

// ---------------------------------------------------------------------------
// ADB protocol helpers
// ---------------------------------------------------------------------------

func adbSend(w io.Writer, payload string) error {
	if len(payload) > 0xFFFF {
		return fmt.Errorf("adb request too long: %d", len(payload))
	}
	buf := make([]byte, 0, 4+len(payload))
	buf = append(buf, fmt.Sprintf("%04x", len(payload))...)
	buf = append(buf, payload...)
	_, err := w.Write(buf)
	return err
}

func adbReadString(r io.Reader) (string, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return "", err
	}
	n, err := strconv.ParseUint(string(hdr[:]), 16, 32)
	if err != nil {
		return "", fmt.Errorf("adb: bad length prefix %q", string(hdr[:]))
	}
	if n == 0 {
		return "", nil
	}
	if n > 1<<20 {
		return "", fmt.Errorf("adb: payload too large: %d", n)
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return "", err
	}
	return string(b), nil
}

func adbReadStatus(r io.Reader) error {
	var b [4]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return err
	}
	switch string(b[:]) {
	case "OKAY":
		return nil
	case "FAIL":
		msg, err := adbReadString(r)
		if err != nil {
			return errors.New("adb: FAIL (no message)")
		}
		return fmt.Errorf("adb: FAIL: %s", msg)
	default:
		return fmt.Errorf("adb: unexpected status %q", string(b[:]))
	}
}

func dialADB(ctx context.Context, addr string, timeout time.Duration) (net.Conn, error) {
	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(30 * time.Second)
	}
	return conn, nil
}

// ---------------------------------------------------------------------------
// stats
// ---------------------------------------------------------------------------

type statEntry struct {
	serial  string
	stream  string
	win     uint64
	total   uint64
	reconn  uint64
	rateBit uint64
	up      int32
	done    int32

	// owned by the housekeeping goroutine (progress + rate sampler)
	prevProg   uint64
	prevProgAt time.Time
	sampTotal  uint64
	sampAt     time.Time

	lastErr  string
	lastErrM sync.Mutex
}

func (e *statEntry) add(n uint64) {
	atomic.AddUint64(&e.total, n)
	atomic.AddUint64(&e.win, n)
}

func (e *statEntry) setUp(v bool) {
	var x int32
	if v {
		x = 1
	}
	atomic.StoreInt32(&e.up, x)
}

func (e *statEntry) isUp() bool { return atomic.LoadInt32(&e.up) == 1 }

func (e *statEntry) setDone(v bool) {
	var x int32
	if v {
		x = 1
	}
	atomic.StoreInt32(&e.done, x)
}

func (e *statEntry) isDone() bool { return atomic.LoadInt32(&e.done) == 1 }

// state reports up / down / done for status and progress output.
func (e *statEntry) state() string {
	if e.isDone() {
		return "done"
	}
	if e.isUp() {
		return "up"
	}
	return "down"
}

func (e *statEntry) setErr(s string) {
	e.lastErrM.Lock()
	e.lastErr = s
	e.lastErrM.Unlock()
}

func (e *statEntry) errString() string {
	e.lastErrM.Lock()
	defer e.lastErrM.Unlock()
	return e.lastErr
}

func (e *statEntry) setRate(kb float64) { atomic.StoreUint64(&e.rateBit, math.Float64bits(kb)) }

func (e *statEntry) rate() float64 { return math.Float64frombits(atomic.LoadUint64(&e.rateBit)) }

type stats struct {
	mu      sync.Mutex
	entries map[string]*statEntry
}

func newStats() *stats { return &stats{entries: map[string]*statEntry{}} }

func (s *stats) get(serial, stream string) *statEntry {
	key := serial + "/" + stream
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.entries[key]; ok {
		return e
	}
	e := &statEntry{serial: serial, stream: stream}
	s.entries[key] = e
	return e
}

// ---------------------------------------------------------------------------
// rotating writer (one per <device, stream>)
// ---------------------------------------------------------------------------

var (
	stdoutMu  sync.Mutex
	errWriter = errors.New("log writer failed")
	// errStreamEnd marks a clean EOF: the remote command finished by itself
	// (e.g. "logread" without -f) rather than a broken connection.
	errStreamEnd = errors.New("command exited")
)

type RotatingWriter struct {
	mu          sync.Mutex
	mgr         *Manager
	serial      string
	stream      string
	dir         string
	bufSize     int
	rotate      int64
	maxFiles    int
	hostTS      bool
	markers     bool
	atLineStart bool
	pendingCR   bool
	scratch     []byte
	scratch2    []byte
	w           *bufio.Writer
	f           *os.File
	path        string
	size        int64
	closed      bool
	st          *statEntry
	re          *regexp.Regexp
}

func newRotatingWriter(m *Manager, serial string, rs *resolvedStream, rt *runtimeConfig, st *statEntry) (*RotatingWriter, error) {
	rw := &RotatingWriter{
		mgr:         m,
		serial:      serial,
		stream:      rs.name,
		dir:         filepath.Join(rt.outDir, safeName(serial), safeName(rs.name)),
		bufSize:     rt.bufSize,
		rotate:      rs.rotateBytes,
		maxFiles:    rs.maxFiles,
		hostTS:      rt.hostTS,
		markers:     rt.markers,
		atLineStart: true,
		scratch:     make([]byte, 0, rt.bufSize+2),
		scratch2:    make([]byte, 0, rt.bufSize+64),
		st:          st,
		re:          regexp.MustCompile("^" + regexp.QuoteMeta(safeName(rs.name)) + `_\d{8}_\d{6}_\d+\.log$`),
	}
	if err := rw.open(); err != nil {
		return nil, err
	}
	m.registerWriter(rw)
	return rw, nil
}

func (rw *RotatingWriter) open() error {
	if err := os.MkdirAll(rw.dir, 0o755); err != nil {
		return err
	}
	rw.cleanup()
	base := safeName(rw.stream)
	for i := 0; i < 64; i++ {
		name := fmt.Sprintf("%s_%s_%06d.log", base, time.Now().Format(fileStamp), rw.mgr.nextSeq())
		path := filepath.Join(rw.dir, name)
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		rw.f, rw.path = f, path
		rw.w = bufio.NewWriterSize(f, rw.bufSize)
		rw.size = 0
		rw.atLineStart = true
		rw.pendingCR = false
		if rw.markers {
			rw.markerLocked("[adblog]", fmt.Sprintf("NEW FILE (stream=%s, file=%s)", rw.stream, name))
		}
		return nil
	}
	return errors.New("rotate: cannot allocate unique log file name")
}

// cleanup deletes the oldest files of THIS <serial,stream> directory only.
func (rw *RotatingWriter) cleanup() {
	if rw.maxFiles <= 0 {
		return
	}
	ents, err := os.ReadDir(rw.dir)
	if err != nil {
		return
	}
	var names []string
	for _, e := range ents {
		if e.IsDir() || !rw.re.MatchString(e.Name()) {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	for len(names) >= rw.maxFiles {
		_ = os.Remove(filepath.Join(rw.dir, names[0]))
		names = names[1:]
	}
}

// markerLocked writes an event marker line, terminating a partial previous line
// first so markers never glue themselves onto device output.
func (rw *RotatingWriter) markerLocked(prefix, text string) {
	if rw.w == nil {
		return
	}
	if !rw.atLineStart {
		_ = rw.w.WriteByte('\n')
	}
	_, _ = fmt.Fprintf(rw.w, "%s%s %s %s =====\n", markerPrefix, prefix, time.Now().Format(tsLayout), text)
	rw.atLineStart = true
	rw.pendingCR = false
}

// EventMarker writes a connection lifecycle marker (only when enabled).
func (rw *RotatingWriter) EventMarker(kind, detail string) {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	if !rw.markers || rw.closed || rw.w == nil {
		return
	}
	rw.markerLocked("[adblog]", kind+" ("+detail+")")
}

// SetOptions applies settings that never need a reconnect.
func (rw *RotatingWriter) SetOptions(hostTS, markers bool, rotate int64, maxFiles int) {
	rw.mu.Lock()
	rw.hostTS = hostTS
	rw.markers = markers
	if rotate > 0 {
		rw.rotate = rotate
	}
	rw.maxFiles = maxFiles
	rw.mu.Unlock()
}

// resetCRState drops a pending CR from the previous connection.
func (rw *RotatingWriter) resetCRState() {
	rw.mu.Lock()
	rw.pendingCR = false
	rw.mu.Unlock()
}

func (rw *RotatingWriter) CurrentFile() string {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	if rw.path == "" {
		return ""
	}
	return filepath.Base(rw.path)
}

// CurrentPath returns the path of the file being written (as constructed from
// out_dir), so the console can show where a stream really lands.
func (rw *RotatingWriter) CurrentPath() string {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	return rw.path
}

func (rw *RotatingWriter) Write(p []byte) (int, error) {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	if rw.closed || rw.w == nil {
		return len(p), nil
	}
	out := p
	if rw.pendingCR || bytesContainCR(out) {
		s := rw.scratch[:0]
		for _, b := range out {
			if b == '\r' {
				rw.pendingCR = true
				continue
			}
			if rw.pendingCR {
				rw.pendingCR = false
				if b != '\n' {
					s = append(s, '\r')
				}
			}
			s = append(s, b)
		}
		rw.scratch = s
		out = s
	}
	if rw.hostTS {
		s := rw.scratch2[:0]
		for _, b := range out {
			if rw.atLineStart {
				s = append(s, '[')
				s = time.Now().AppendFormat(s, tsLayout)
				s = append(s, ']', ' ')
				rw.atLineStart = false
			}
			s = append(s, b)
			if b == '\n' {
				rw.atLineStart = true
			}
		}
		rw.scratch2 = s
		out = s
	} else if len(out) > 0 {
		rw.atLineStart = out[len(out)-1] == '\n'
	}
	if len(out) == 0 {
		return len(p), nil
	}
	if rw.size > 0 && rw.size+int64(len(out)) > rw.rotate {
		if err := rw.rotateLocked(); err != nil {
			return 0, err
		}
	}
	if _, err := rw.w.Write(out); err != nil {
		return 0, err
	}
	rw.size += int64(len(out))
	if rw.st != nil {
		rw.st.add(uint64(len(out)))
	}
	return len(p), nil
}

func bytesContainCR(p []byte) bool {
	for _, b := range p {
		if b == '\r' {
			return true
		}
	}
	return false
}

func (rw *RotatingWriter) rotateLocked() error {
	if rw.w != nil {
		_ = rw.w.Flush()
	}
	if rw.f != nil {
		_ = rw.f.Sync()
		_ = rw.f.Close()
	}
	rw.w, rw.f = nil, nil
	return rw.open()
}

func (rw *RotatingWriter) Sync() error {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	if rw.closed || rw.w == nil || rw.f == nil {
		return nil
	}
	if err := rw.w.Flush(); err != nil {
		return err
	}
	return rw.f.Sync()
}

func (rw *RotatingWriter) Close() {
	rw.mu.Lock()
	if rw.closed {
		rw.mu.Unlock()
		return
	}
	rw.closed = true
	if rw.w != nil {
		_ = rw.w.Flush()
	}
	if rw.f != nil {
		_ = rw.f.Sync()
		_ = rw.f.Close()
	}
	rw.w, rw.f = nil, nil
	rw.mu.Unlock()
	rw.mgr.unregisterWriter(rw)
}

// ---------------------------------------------------------------------------
// manager: device lifecycle + per-stream workers
// ---------------------------------------------------------------------------

type streamHandle struct {
	cancel context.CancelFunc
	key    string
}

type deviceEntry struct {
	serial  string
	ctx     context.Context
	cancel  context.CancelFunc
	streams map[string]*streamHandle
}

// streamPidPath is where the device side records the PID of the command it is
// running for a stream, so a disconnect, a graceful exit or the next start can
// kill it instead of leaving orphan processes behind.
func streamPidPath(name string) string {
	return "/tmp/adblog_" + safeName(name) + ".pid"
}

// shellQuote wraps s in single quotes for sh -c (escaping embedded quotes).
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// wrapStreamCommand makes the device record the command's PID before running
// it: "echo $$ >/tmp/adblog_x.pid; exec sh -c '<cmd>'". The outer shell execs
// sh (same PID), which in turn usually execs a simple command, so killing the
// recorded PID stops the log command itself.
func wrapStreamCommand(name, cmd string) string {
	return fmt.Sprintf("echo $$ >%s 2>/dev/null; exec sh -c %s", streamPidPath(name), shellQuote(cmd))
}

// cleanupStreamCommand kills the device side process recorded for a stream and
// removes the PID file (silent no-op when it is missing or already dead).
func cleanupStreamCommand(name string) string {
	p := streamPidPath(name)
	return fmt.Sprintf("if [ -s %s ]; then kill $(cat %s) 2>/dev/null; rm -f %s; fi", p, p, p)
}

type Manager struct {
	root  context.Context
	wg    sync.WaitGroup
	rt    atomic.Pointer[runtimeConfig]
	start time.Time

	spawnMu sync.Mutex
	closing bool

	mu      sync.Mutex
	active  map[string]*deviceEntry
	present map[string]string // serial -> adb state from track-devices

	reloadMu sync.Mutex

	watchMu     sync.Mutex
	watchCancel context.CancelFunc

	writersMu sync.Mutex
	writers   map[*RotatingWriter]struct{}

	stats *stats

	dialFail    int64
	restartCh   chan struct{}
	lastRestart time.Time
	seq         uint64

	outMu     sync.Mutex
	outPrefix string
	outStamp  string

	diagMu       sync.Mutex
	adbDown      bool
	adbErrText   string
	adbBinErr    string
	hintedNoDev  bool
	hintedStates map[string]string
}

func newManager(ctx context.Context) *Manager {
	return &Manager{
		root:      ctx,
		start:     time.Now(),
		active:    map[string]*deviceEntry{},
		present:   map[string]string{},
		writers:   map[*RotatingWriter]struct{}{},
		stats:     newStats(),
		restartCh: make(chan struct{}, 1),
	}
}

// Compile validates cfg and resolves <out_dir>_<timestamp>. The timestamp is
// generated on first use and only changes when the directory prefix changes,
// so re-saving unrelated settings never moves the log directory.
func (m *Manager) Compile(cfg *Config) (*runtimeConfig, error) {
	prefix := normalizeOutPrefix(cfg.OutDir)
	m.outMu.Lock()
	defer m.outMu.Unlock()
	stamp := m.outStamp
	changed := prefix != m.outPrefix || stamp == ""
	if changed {
		stamp = time.Now().Format(fileStamp)
	}
	rt, err := compileConfig(cfg, stamp)
	if err != nil {
		return nil, err
	}
	if changed {
		m.outPrefix, m.outStamp = prefix, stamp
	}
	return rt, nil
}

func (m *Manager) nextSeq() uint64 { return atomic.AddUint64(&m.seq, 1) }

// goTrack adds to the WaitGroup under a lock so Shutdown can never race with a
// late hot-reload spawning new goroutines.
func (m *Manager) goTrack(fn func()) bool {
	m.spawnMu.Lock()
	if m.closing {
		m.spawnMu.Unlock()
		return false
	}
	m.wg.Add(1)
	m.spawnMu.Unlock()
	go func() {
		defer m.wg.Done()
		fn()
	}()
	return true
}

func (m *Manager) registerWriter(rw *RotatingWriter) {
	m.writersMu.Lock()
	m.writers[rw] = struct{}{}
	m.writersMu.Unlock()
}

func (m *Manager) unregisterWriter(rw *RotatingWriter) {
	m.writersMu.Lock()
	delete(m.writers, rw)
	m.writersMu.Unlock()
}

func (m *Manager) writerSnapshot() []*RotatingWriter {
	m.writersMu.Lock()
	list := make([]*RotatingWriter, 0, len(m.writers))
	for rw := range m.writers {
		list = append(list, rw)
	}
	m.writersMu.Unlock()
	return list
}

func (m *Manager) Start(rt *runtimeConfig) {
	m.rt.Store(rt)
	m.goTrack(m.housekeep)
	// Always run the restarter: it blocks on restartCh, so it costs nothing
	// while auto_restart is off, and enabling the flag from the web console
	// then works without restarting the process.
	m.goTrack(m.restarter)
	m.startWatcher()
}

func (m *Manager) startWatcher() {
	m.watchMu.Lock()
	defer m.watchMu.Unlock()
	if m.watchCancel != nil {
		m.watchCancel()
		m.watchCancel = nil
	}
	ctx, cancel := context.WithCancel(m.root)
	m.watchCancel = cancel
	rt := m.rt.Load()
	if rt.watch {
		if !m.goTrack(func() { m.watchLoop(ctx) }) {
			cancel()
		}
	} else {
		if !m.goTrack(func() { m.discoverOnce(ctx) }) {
			cancel()
		}
	}
}

func (m *Manager) Shutdown() {
	m.spawnMu.Lock()
	m.closing = true
	m.spawnMu.Unlock()
	m.watchMu.Lock()
	if m.watchCancel != nil {
		m.watchCancel()
		m.watchCancel = nil
	}
	m.watchMu.Unlock()
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	if t := m.rt.Load().exitTimeout; t > 0 {
		select {
		case <-done:
		case <-time.After(t):
			logf("shutdown: timeout after %s waiting for streams, forcing exit", t)
		}
	} else {
		<-done
	}
}

// ---- device table ----

func (m *Manager) startDeviceLocked(serial string, rt *runtimeConfig) {
	dctx, cancel := context.WithCancel(m.root)
	de := &deviceEntry{serial: serial, ctx: dctx, cancel: cancel, streams: map[string]*streamHandle{}}
	m.active[serial] = de
	names := make([]string, 0, len(rt.streams))
	for _, rs := range rt.streams {
		names = append(names, rs.name)
		m.startStreamLocked(de, rs, rt)
	}
	logf("device online: %s streams=[%s]", serial, strings.Join(names, ","))
}

func (m *Manager) stopDeviceLocked(serial, reason string) {
	de := m.active[serial]
	if de == nil {
		return
	}
	delete(m.active, serial)
	for name, sh := range de.streams {
		sh.cancel()
		delete(de.streams, name)
	}
	de.cancel()
	logf("device offline: %s (%s)", serial, reason)
}

func (m *Manager) startStreamLocked(de *deviceEntry, rs *resolvedStream, rt *runtimeConfig) {
	sctx, cancel := context.WithCancel(de.ctx)
	de.streams[rs.name] = &streamHandle{cancel: cancel, key: rs.key}
	st := m.stats.get(de.serial, rs.name)
	st.setDone(false)
	serial, name := de.serial, rs.name
	if !m.goTrack(func() { m.runStream(sctx, serial, name, rt, st) }) {
		cancel()
	}
}

// reconcileLocked aligns the running <device, stream> set with rt. When
// restartDone is true, streams whose command already finished (one-shot
// commands such as plain "logread") are run again.
func (m *Manager) reconcileLocked(rt *runtimeConfig, restartDone bool) {
	var toStop []string
	for serial, de := range m.active {
		if !rt.allowed(serial) || m.present[serial] != "device" {
			toStop = append(toStop, serial)
			continue
		}
		// stop streams that disappeared, whose resolved config changed, or
		// (on an explicit config save) that already finished
		for name, sh := range de.streams {
			rs := rt.streamMap[name]
			done := restartDone && m.stats.get(de.serial, name).isDone()
			if rs == nil || rs.key != sh.key || done {
				sh.cancel()
				delete(de.streams, name)
			}
		}
		// start streams that are newly configured
		for _, rs := range rt.streams {
			if _, ok := de.streams[rs.name]; !ok {
				m.startStreamLocked(de, rs, rt)
			}
		}
	}
	for _, serial := range toStop {
		m.stopDeviceLocked(serial, "left device state or not whitelisted")
	}
	for serial, state := range m.present {
		if state != "device" || !rt.allowed(serial) {
			continue
		}
		if m.active[serial] == nil {
			m.startDeviceLocked(serial, rt)
		}
	}
}

// ApplyConfig swaps in a compiled config and hot-applies it (diff apply).
func (m *Manager) ApplyConfig(rt *runtimeConfig) {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()
	old := m.rt.Load()
	m.rt.Store(rt)

	// 1) options that never require a reconnect
	for _, rw := range m.writerSnapshot() {
		if rs := rt.streamMap[rw.stream]; rs != nil {
			rw.SetOptions(rt.hostTS, rt.markers, rs.rotateBytes, rs.maxFiles)
		}
	}
	// 2) watcher mode change
	if old == nil || old.watch != rt.watch {
		m.startWatcher()
	}
	// 3) device / stream set reconciliation (a manual save also re-arms
	// one-shot streams whose command already finished)
	m.mu.Lock()
	m.reconcileLocked(rt, true)
	m.mu.Unlock()
}

func (m *Manager) applyList(list string) {
	present := map[string]string{}
	for _, line := range strings.Split(list, "\n") {
		f := strings.Fields(line)
		if len(f) >= 2 {
			present[f[0]] = f[1]
		}
	}
	rt := m.rt.Load()
	m.mu.Lock()
	m.present = present
	m.reconcileLocked(rt, false)
	m.mu.Unlock()
	m.logListHints(rt, present)
}

// logListHints prints actionable one-shot hints for devices that are present
// but not being captured (offline/unauthorized), excluded by the whitelist, or
// when no device is connected at all.
func (m *Manager) logListHints(rt *runtimeConfig, present map[string]string) {
	m.diagMu.Lock()
	defer m.diagMu.Unlock()
	if m.hintedStates == nil {
		m.hintedStates = map[string]string{}
	}
	anyDevice := false
	for serial, st := range present {
		if st == "device" {
			anyDevice = true
			delete(m.hintedStates, serial)
			if !rt.allowed(serial) {
				key := "wl:" + serial
				if m.hintedStates[key] == "" {
					m.hintedStates[key] = "1"
					logf("hint: device %s is online but not in the whitelist (serials) -- add it there or clear the whitelist to capture it", serial)
				}
			}
			continue
		}
		if m.hintedStates[serial] == st {
			continue
		}
		m.hintedStates[serial] = st
		if st == "unauthorized" {
			logf("hint: device %s is unauthorized -- confirm the ADB authorization on the device side (or restart adbd / replug); it is captured automatically once its state becomes 'device'", serial)
		} else {
			logf("hint: device %s is %s -- replug it or restart adbd; it is captured once its state is 'device'", serial, st)
		}
	}
	for serial := range m.hintedStates {
		if strings.HasPrefix(serial, "wl:") {
			if st, ok := present[strings.TrimPrefix(serial, "wl:")]; !ok || st != "device" {
				delete(m.hintedStates, serial)
			}
			continue
		}
		if _, ok := present[serial]; !ok {
			delete(m.hintedStates, serial)
		}
	}
	if !anyDevice {
		if !m.hintedNoDev {
			m.hintedNoDev = true
			if len(present) == 0 {
				logf("hint: adb server %s reports no devices -- connect the device over USB and make sure adbd is running on it ('adb devices' should list it as 'device')", rt.server)
			}
		}
	} else {
		m.hintedNoDev = false
	}
}

// ---- watcher ----

func (m *Manager) watchLoop(ctx context.Context) {
	backoff := m.rt.Load().backoffMin
	for {
		if ctx.Err() != nil {
			return
		}
		hs, err := m.watchOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		rt := m.rt.Load()
		if hs {
			backoff = rt.backoffMin
			logf("watcher: track-devices closed (%v), reconnect in %s", err, backoff)
		} else {
			logf("watcher: connect failed (%v), retry in %s", err, backoff)
		}
		if !sleepCtx(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff, rt.backoffMax)
	}
}

func (m *Manager) watchOnce(ctx context.Context) (bool, error) {
	rt := m.rt.Load()
	conn, err := dialADB(ctx, rt.server, rt.dialTimeout)
	if err != nil {
		m.noteDialFail(err)
		return false, err
	}
	done := make(chan struct{})
	defer close(done)
	defer conn.Close()
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-done:
		}
	}()
	_ = conn.SetWriteDeadline(time.Now().Add(rt.dialTimeout))
	if err := adbSend(conn, "host:track-devices"); err != nil {
		return false, err
	}
	if err := adbReadStatus(conn); err != nil {
		return false, err
	}
	m.noteDialOK()
	// track-devices is an event stream: silence just means "no device change".
	// Never put a read deadline on it (liveness comes from TCP keepalive).
	for {
		if ctx.Err() != nil {
			return true, ctx.Err()
		}
		list, err := adbReadString(conn)
		if err != nil {
			return true, err
		}
		m.applyList(list)
	}
}

func (m *Manager) discoverOnce(ctx context.Context) {
	rt := m.rt.Load()
	conn, err := dialADB(ctx, rt.server, rt.dialTimeout)
	if err != nil {
		m.noteDialFail(err)
		logf("discover: %v", err)
		return
	}
	defer conn.Close()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-done:
		}
	}()
	_ = conn.SetWriteDeadline(time.Now().Add(rt.dialTimeout))
	if err := adbSend(conn, "host:devices"); err != nil {
		logf("discover: %v", err)
		return
	}
	if err := adbReadStatus(conn); err != nil {
		logf("discover: %v", err)
		return
	}
	list, err := adbReadString(conn)
	if err != nil {
		logf("discover: %v", err)
		return
	}
	m.applyList(list)
}

// ---- adb server restart (debounced) ----

func (m *Manager) noteDialFail(err error) {
	rt := m.rt.Load()
	m.noteServerDown(rt, err)
	if !rt.autoRestart {
		return
	}
	if atomic.AddInt64(&m.dialFail, 1) >= int64(rt.restartAfter) {
		atomic.StoreInt64(&m.dialFail, 0)
		select {
		case m.restartCh <- struct{}{}:
		default:
		}
	}
}

func (m *Manager) noteDialOK() {
	atomic.StoreInt64(&m.dialFail, 0)
	m.diagMu.Lock()
	was := m.adbDown
	m.adbDown = false
	m.adbErrText = ""
	m.diagMu.Unlock()
	if was {
		logf("hint: adb server reachable again at %s", m.rt.Load().server)
	}
}

// noteServerDown records that the adb server could not be reached and logs an
// actionable hint once per outage (not on every retry).
func (m *Manager) noteServerDown(rt *runtimeConfig, err error) {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	m.diagMu.Lock()
	first := !m.adbDown
	m.adbDown = true
	m.adbErrText = msg
	m.diagMu.Unlock()
	if first {
		logf("hint: adb server unreachable at %s (%s) -- start it with 'adb start-server' (or the adb server your device tools use), check the 'server' setting, or enable auto_restart with a valid adb_path", rt.server, msg)
	}
}

func (m *Manager) restarter() {
	for {
		select {
		case <-m.root.Done():
			return
		case <-m.restartCh:
			rt := m.rt.Load()
			if d := time.Since(m.lastRestart); d < rt.restartCooldown {
				logf("adb restart skipped: cooldown (%s since last)", d.Round(time.Second))
				continue
			}
			m.lastRestart = time.Now()
			m.startAdbServer(rt)
		}
	}
}

func (m *Manager) startAdbServer(rt *runtimeConfig) {
	if _, err := exec.LookPath(rt.adbPath); err != nil {
		m.diagMu.Lock()
		m.adbBinErr = err.Error()
		m.diagMu.Unlock()
		logf("adb restart: binary %q not found: %v -- hint: install adb (Android platform-tools, e.g. 'adb' in PATH) or set adb_path to the full path of adb", rt.adbPath, err)
		return
	}
	m.diagMu.Lock()
	m.adbBinErr = ""
	m.diagMu.Unlock()
	ctx, cancel := context.WithTimeout(m.root, 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, rt.adbPath, "start-server").CombinedOutput()
	if err != nil {
		logf("adb restart: '%s start-server' failed: %v: %s", rt.adbPath, err, strings.TrimSpace(string(out)))
		return
	}
	logf("adb restart: '%s start-server' completed", rt.adbPath)
}

// ---- stream worker ----

func (m *Manager) runStream(ctx context.Context, serial, name string, rt *runtimeConfig, st *statEntry) {
	backoff := rt.backoffMin
	var rw *RotatingWriter
	defer func() {
		if rw != nil {
			rw.Close()
		}
		// never leave the device side command running after we stop
		m.cleanupDeviceProc(serial, name)
	}()
	for {
		if ctx.Err() != nil {
			return
		}
		rt = m.rt.Load()
		rs := rt.streamMap[name]
		if rs == nil {
			return // stream was removed by a hot reload
		}
		// drop a command left over from a previous attempt / previous run
		m.cleanupDeviceProc(serial, name)
		if rw == nil {
			w, err := newRotatingWriter(m, serial, rs, rt, st)
			if err != nil {
				logf("stream %s/%s: open output failed: %v (retry in %s)", serial, name, err, backoff)
				st.setErr(err.Error())
				if !sleepCtx(ctx, backoff) {
					return
				}
				backoff = nextBackoff(backoff, rt.backoffMax)
				continue
			}
			rw = w
		} else {
			rw.SetOptions(rt.hostTS, rt.markers, rs.rotateBytes, rs.maxFiles)
		}
		buf := make([]byte, rt.bufSize)
		runStart := time.Now()
		hs, err := m.streamOnce(ctx, rw, serial, rs, rt, buf, st)
		if ctx.Err() != nil {
			if hs {
				rw.EventMarker("DISCONNECTED", "reason=stream stopped")
			}
			return
		}
		// A clean EOF is either "the command finished by itself" (e.g. plain
		// "logread") or "the adb server died". Ask the server which one:
		// if it answers and still lists the device, the command is done and
		// re-running it would only duplicate output.
		if errors.Is(err, errStreamEnd) {
			if state, serverOK := m.probeDeviceState(ctx, serial); serverOK {
				if rs.interval > 0 && state == "device" {
					// Periodic snapshot stream: run the command again every
					// interval; it stays "up" and is never marked done.
					st.setErr("")
					if wait := rs.interval - time.Since(runStart); wait > 0 {
						if !sleepCtx(ctx, wait) {
							return
						}
					}
					backoff = rt.backoffMin
					continue
				}
				st.setErr("command exited")
				st.setUp(false)
				st.setDone(true)
				rw.EventMarker("FINISHED", fmt.Sprintf("stream=%s, cmd=%q", name, rs.cmd))
				logf("stream %s/%s: command exited (device=%s), not reconnecting", serial, name, state)
				return
			}
		}
		st.setErr(err.Error())
		st.setUp(false)
		if hs {
			backoff = rt.backoffMin
			atomic.AddUint64(&st.reconn, 1)
			rw.EventMarker("DISCONNECTED", "reason="+err.Error())
			logf("stream %s/%s: disconnected (%v), reconnect in %s", serial, name, err, backoff)
		} else {
			logf("stream %s/%s: connect failed (%v), retry in %s", serial, name, err, backoff)
		}
		if errors.Is(err, errWriter) {
			logf("stream %s/%s: output error, recreating writer", serial, name)
			rw.Close()
			rw = nil
		}
		if !sleepCtx(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff, rt.backoffMax)
	}
}

// probeDeviceState asks the adb server for the current state of one serial.
// Used after a clean EOF to tell "the command finished" from "the adb server
// died": both appear as EOF on the stream socket.
func (m *Manager) probeDeviceState(ctx context.Context, serial string) (string, bool) {
	rt := m.rt.Load()
	conn, err := dialADB(ctx, rt.server, 2*time.Second)
	if err != nil {
		return "", false
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if err := adbSend(conn, "host:devices"); err != nil {
		return "", false
	}
	if err := adbReadStatus(conn); err != nil {
		return "", false
	}
	list, err := adbReadString(conn)
	if err != nil {
		return "", false
	}
	for _, line := range strings.Split(list, "\n") {
		f := strings.Fields(line)
		if len(f) >= 2 && f[0] == serial {
			return f[1], true
		}
	}
	return "", true
}

// streamOnce runs one connection lifetime: transport + service handshake and a
// raw byte copy loop with a reused buffer and per-read deadline.
// cleanupDeviceProc kills the device side command started for this stream. It
// uses its own short timeout and no backoff/diagnostic accounting, so it also
// works while shutting down or when the stream context is already cancelled.
func (m *Manager) cleanupDeviceProc(serial, name string) {
	rt := m.rt.Load()
	if rt == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := dialADB(ctx, rt.server, rt.dialTimeout)
	if err != nil {
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if err := adbSend(conn, "host:transport:"+serial); err != nil {
		return
	}
	if err := adbReadStatus(conn); err != nil {
		return
	}
	cmd := cleanupStreamCommand(name)
	service := "exec:" + cmd
	if !rt.useExec {
		service = "shell:" + cmd
	}
	if err := adbSend(conn, service); err != nil {
		return
	}
	if err := adbReadStatus(conn); err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(conn, 4096))
}

func (m *Manager) streamOnce(ctx context.Context, rw *RotatingWriter, serial string, rs *resolvedStream, rt *runtimeConfig, buf []byte, st *statEntry) (bool, error) {
	conn, err := dialADB(ctx, rt.server, rt.dialTimeout)
	if err != nil {
		m.noteDialFail(err)
		return false, err
	}
	done := make(chan struct{})
	defer close(done)
	defer conn.Close()
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-done:
		}
	}()

	_ = conn.SetWriteDeadline(time.Now().Add(rt.dialTimeout))
	if err := adbSend(conn, "host:transport:"+serial); err != nil {
		return false, err
	}
	if err := adbReadStatus(conn); err != nil {
		return false, err
	}
	wrapped := wrapStreamCommand(rs.name, rs.cmd)
	service := "exec:" + wrapped
	if !rt.useExec {
		service = "shell:" + wrapped
	}
	if err := adbSend(conn, service); err != nil {
		return false, err
	}
	if err := adbReadStatus(conn); err != nil {
		return false, err
	}
	_ = conn.SetWriteDeadline(time.Time{})
	m.noteDialOK()
	st.setErr("")
	st.setUp(true)
	rw.resetCRState()
	if rs.interval > 0 {
		// periodic snapshot: one marker per run keeps the boundaries readable
		rw.EventMarker("RUN", fmt.Sprintf("stream=%s, cmd=%q", rs.name, rs.cmd))
	} else if n := atomic.LoadUint64(&st.reconn); n > 0 {
		rw.EventMarker("RECONNECTED", fmt.Sprintf("attempt=%d", n))
	} else {
		rw.EventMarker("CONNECTED", fmt.Sprintf("stream=%s, cmd=%q", rs.name, rs.cmd))
	}
	logf("stream %s/%s: capturing (cmd=%q)", serial, rs.name, rs.cmd)

	for {
		if ctx.Err() != nil {
			return true, ctx.Err()
		}
		if rs.timeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(rs.timeout))
		} else {
			_ = conn.SetReadDeadline(time.Time{})
		}
		n, rerr := conn.Read(buf)
		if n > 0 {
			if _, werr := rw.Write(buf[:n]); werr != nil {
				return true, fmt.Errorf("%w: %v", errWriter, werr)
			}
		}
		if rerr != nil {
			if ne, ok := rerr.(net.Error); ok && ne.Timeout() {
				return true, fmt.Errorf("idle timeout after %s", rs.timeout)
			}
			if errors.Is(rerr, io.EOF) {
				return true, errStreamEnd
			}
			return true, rerr
		}
	}
}

// ---- operations exposed to the web console ----

func (m *Manager) SyncAll() int {
	n := 0
	for _, rw := range m.writerSnapshot() {
		if err := rw.Sync(); err == nil {
			n++
		}
	}
	return n
}

// ---- status snapshot (no disk IO, safe for frequent polling) ----

type apiStream struct {
	Name       string  `json:"name"`
	Cmd        string  `json:"cmd"`
	Timeout    string  `json:"timeout"`
	Interval   float64 `json:"interval"`
	State      string  `json:"state"`
	RateKBs    float64 `json:"rate_kbs"`
	TotalBytes uint64  `json:"total_bytes"`
	Reconnects uint64  `json:"reconnects"`
	LastError  string  `json:"last_error"`
	File       string  `json:"file"`
	Path       string  `json:"path"`
}

type apiDevice struct {
	Serial  string      `json:"serial"`
	Alias   string      `json:"alias"`
	State   string      `json:"state"`
	Managed bool        `json:"managed"`
	Streams []apiStream `json:"streams"`
}

// apiProblem is one readiness problem with an actionable hint. Text is
// bilingual (Chinese / English) because it is rendered directly in the UI.
type apiProblem struct {
	Code  string `json:"code"`
	Level string `json:"level"` // error | warn | info
	Text  string `json:"text"`
}

type statusResp struct {
	Time       string       `json:"time"`
	UptimeSec  int          `json:"uptime_sec"`
	Goroutines int          `json:"goroutines"`
	Server     string       `json:"server"`
	OutDir     string       `json:"out_dir"`
	HostTS     bool         `json:"host_ts"`
	Markers    bool         `json:"event_markers"`
	Devices    []apiDevice  `json:"devices"`
	Problems   []apiProblem `json:"problems"`
}

func (m *Manager) Status() statusResp {
	rt := m.rt.Load()
	resp := statusResp{
		Time:       time.Now().Format(tsLayout),
		UptimeSec:  int(time.Since(m.start).Seconds()),
		Goroutines: runtime.NumGoroutine(),
		Server:     rt.server,
		OutDir:     rt.outDir,
		HostTS:     rt.hostTS,
		Markers:    rt.markers,
	}
	files := map[string]string{}
	paths := map[string]string{}
	for _, rw := range m.writerSnapshot() {
		files[rw.serial+"/"+rw.stream] = rw.CurrentFile()
		paths[rw.serial+"/"+rw.stream] = rw.CurrentPath()
	}
	m.mu.Lock()
	present := make(map[string]string, len(m.present))
	for k, v := range m.present {
		present[k] = v
	}
	all := map[string]bool{}
	for s := range m.present {
		all[s] = true
	}
	for s := range m.active {
		all[s] = true
	}
	serials := make([]string, 0, len(all))
	for s := range all {
		serials = append(serials, s)
	}
	sort.Strings(serials)
	for _, serial := range serials {
		dev := apiDevice{
			Serial: serial,
			Alias:  rt.aliases[serial],
			State:  m.present[serial],
		}
		if dev.State == "" {
			dev.State = "absent"
		}
		de := m.active[serial]
		if de != nil {
			dev.Managed = true
			for name := range de.streams {
				st := m.stats.get(serial, name)
				as := apiStream{
					Name:       name,
					State:      st.state(),
					RateKBs:    st.rate(),
					TotalBytes: atomic.LoadUint64(&st.total),
					Reconnects: atomic.LoadUint64(&st.reconn),
					LastError:  st.errString(),
					File:       files[serial+"/"+name],
					Path:       paths[serial+"/"+name],
				}
				if rs := rt.streamMap[name]; rs != nil {
					as.Cmd = rs.cmd
					if rs.interval > 0 {
						as.Interval = float64(rs.interval) / float64(time.Second)
					}
					if rs.timeout > 0 {
						as.Timeout = rs.timeout.String()
					} else {
						as.Timeout = "0"
					}
					if as.Cmd == "" {
						as.Cmd = rs.cmd
					}
				}
				if as.Cmd == "" {
					as.Cmd = "(removed)"
				}
				dev.Streams = append(dev.Streams, as)
			}
			sort.Slice(dev.Streams, func(i, j int) bool { return dev.Streams[i].Name < dev.Streams[j].Name })
		}
		resp.Devices = append(resp.Devices, dev)
	}
	m.mu.Unlock()
	if resp.Devices == nil {
		resp.Devices = []apiDevice{}
	}
	for i := range resp.Devices {
		if resp.Devices[i].Streams == nil {
			resp.Devices[i].Streams = []apiStream{}
		}
	}
	resp.Problems = m.buildProblems(rt, present, resp.Devices)
	if resp.Problems == nil {
		resp.Problems = []apiProblem{}
	}
	return resp
}

// buildProblems turns the current readiness state into actionable hints shown
// in the console and in /api/status: unreachable adb server, missing adb
// binary, devices stuck in offline/unauthorized, whitelist exclusions and the
// "no device at all" case. Texts are bilingual because the UI renders them.
func (m *Manager) buildProblems(rt *runtimeConfig, present map[string]string, devices []apiDevice) []apiProblem {
	var out []apiProblem
	m.diagMu.Lock()
	adbDown, adbErr, adbBinErr := m.adbDown, m.adbErrText, m.adbBinErr
	m.diagMu.Unlock()

	if adbDown {
		out = append(out, apiProblem{Code: "adb_server_unreachable", Level: "error", Text: fmt.Sprintf(
			"无法连接 ADB Server（%s）：%s。请先启动 adb server，例如执行 \"adb start-server\"，或在配置里把 server 改成正确的地址，或开启 auto_restart 并填好 adb_path。 / Cannot reach the ADB server (%s): %s. Start it first (e.g. run \"adb start-server\"), fix the \"server\" address, or enable auto_restart with a valid adb_path.",
			rt.server, adbErr, rt.server, adbErr)})
	}
	if rt.autoRestart && adbBinErr != "" {
		out = append(out, apiProblem{Code: "adb_binary_missing", Level: "warn", Text: fmt.Sprintf(
			"auto_restart 已打开但找不到 adb 命令（adb_path=%q）：%s。请安装 adb（Android platform-tools，保证 adb 在 PATH 中）或把 adb_path 改成 adb 的完整路径。 / auto_restart is on but the adb binary %q was not found: %s. Install adb (platform-tools, on PATH) or set adb_path to its full path.",
			rt.adbPath, adbBinErr, rt.adbPath, adbBinErr)})
	}

	anyDevice, anyManaged := false, false
	var notReady []string
	for serial, st := range present {
		if st == "device" {
			anyDevice = true
		} else {
			notReady = append(notReady, serial)
		}
	}
	for _, d := range devices {
		if d.Managed {
			anyManaged = true
			anyDevice = true
		}
	}
	sort.Strings(notReady)
	for _, serial := range notReady {
		st := present[serial]
		zh := "请重新插拔设备或重启设备上的 adbd"
		en := "replug the device or restart adbd on it"
		if st == "unauthorized" {
			zh = "请在设备侧确认 ADB 授权（或重启 adbd / 重新插拔）"
			en = "confirm the ADB authorization on the device side (or restart adbd / replug)"
		}
		out = append(out, apiProblem{Code: "device_not_ready", Level: "warn", Text: fmt.Sprintf(
			"设备 %s 当前状态是 %s，尚未抓取。请%s；状态变为 device 后会自动开始抓取。 / Device %s is %s and not captured yet: %s. It starts automatically once its state becomes 'device'.",
			serial, st, zh, serial, st, en)})
	}
	if adbDown {
		return out
	}
	if len(rt.serials) > 0 {
		var excluded []string
		for serial, st := range present {
			if st == "device" && !rt.allowed(serial) {
				excluded = append(excluded, serial)
			}
		}
		sort.Strings(excluded)
		if len(excluded) > 0 {
			list := strings.Join(excluded, ", ")
			out = append(out, apiProblem{Code: "whitelist_excludes_device", Level: "info", Text: fmt.Sprintf(
				"设备 %s 在线但不在白名单（serials）中，因此没有抓取。要抓它请在页面勾选白名单，或把 serials 清空。 / Device(s) %s are online but not in the whitelist (serials), so they are not captured: tick them in the whitelist or clear serials.",
				list, list)})
		}
	}
	if !anyDevice && !anyManaged {
		out = append(out, apiProblem{Code: "no_devices", Level: "warn", Text: fmt.Sprintf(
			"ADB Server（%s）上没有可用设备。请确认设备已用 USB 连接、设备上的 adbd 正在运行，并且 \"adb devices\" 能看到该设备为 device 状态。 / The ADB server (%s) reports no usable device. Check the USB connection, that adbd is running on the device, and that \"adb devices\" lists it as 'device'.",
			rt.server, rt.server)})
	}
	return out
}

// ---------------------------------------------------------------------------
// housekeeping: periodic fsync, rate sampling, stats and progress
// ---------------------------------------------------------------------------

func (m *Manager) housekeep() {
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	now := time.Now()
	rt := m.rt.Load()
	nextSync := now.Add(rt.syncInterval)
	nextStats := now.Add(rt.statsInterval)
	nextProg := now.Add(rt.progressInterval)
	nextRate := now.Add(2 * time.Second)
	clamp := func(cur time.Time, iv time.Duration, now time.Time) time.Time {
		if iv > 0 && cur.After(now.Add(iv)) {
			return now.Add(iv)
		}
		return cur
	}
	for {
		select {
		case <-m.root.Done():
			return
		case now := <-tick.C:
			rt := m.rt.Load()
			nextSync = clamp(nextSync, rt.syncInterval, now)
			nextStats = clamp(nextStats, rt.statsInterval, now)
			nextProg = clamp(nextProg, rt.progressInterval, now)
			if rt.syncInterval > 0 && !now.Before(nextSync) {
				m.syncAll()
				nextSync = now.Add(rt.syncInterval)
			}
			if !now.Before(nextRate) {
				m.sampleRates(now)
				nextRate = now.Add(2 * time.Second)
			}
			if rt.statsInterval > 0 && !now.Before(nextStats) {
				m.printStats()
				nextStats = now.Add(rt.statsInterval)
			}
			if rt.progressInterval > 0 && !now.Before(nextProg) {
				m.printProgress()
				nextProg = now.Add(rt.progressInterval)
			}
		}
	}
}

func (m *Manager) syncAll() {
	for _, rw := range m.writerSnapshot() {
		if err := rw.Sync(); err != nil && m.root.Err() == nil {
			logf("stream %s/%s: sync failed: %v", rw.serial, rw.stream, err)
		}
	}
}

// sampleRates updates the per-stream KB/s figure used by /api/status.
func (m *Manager) sampleRates(now time.Time) {
	m.stats.mu.Lock()
	entries := make([]*statEntry, 0, len(m.stats.entries))
	for _, e := range m.stats.entries {
		entries = append(entries, e)
	}
	m.stats.mu.Unlock()
	for _, e := range entries {
		total := atomic.LoadUint64(&e.total)
		var delta uint64
		elapsed := 2 * time.Second
		if !e.sampAt.IsZero() {
			if d := now.Sub(e.sampAt); d > 0 {
				elapsed = d
			}
			if total > e.sampTotal {
				delta = total - e.sampTotal
			}
		}
		e.sampTotal = total
		e.sampAt = now
		e.setRate(float64(delta) / elapsed.Seconds() / 1024)
	}
}

func (m *Manager) printStats() {
	m.mu.Lock()
	ndev := len(m.active)
	m.mu.Unlock()

	m.stats.mu.Lock()
	var lines []string
	for _, e := range m.stats.entries {
		win := atomic.SwapUint64(&e.win, 0)
		l := fmt.Sprintf("  %s/%s 1min=%.1fKB total=%.2fMB reconnects=%d",
			e.serial, e.stream, float64(win)/1024.0,
			float64(atomic.LoadUint64(&e.total))/(1<<20),
			atomic.LoadUint64(&e.reconn))
		if s := e.errString(); s != "" {
			l += " last_err=" + s
		}
		lines = append(lines, l)
	}
	m.stats.mu.Unlock()
	sort.Strings(lines)
	logf("stats: devices=%d streams=%d goroutines=%d", ndev, len(lines), runtime.NumGoroutine())
	for _, l := range lines {
		logf("%s", l)
	}
}

func (m *Manager) printProgress() {
	writers := m.writerSnapshot()
	if len(writers) == 0 {
		return
	}
	sort.Slice(writers, func(i, j int) bool {
		if writers[i].serial != writers[j].serial {
			return writers[i].serial < writers[j].serial
		}
		return writers[i].stream < writers[j].stream
	})
	now := time.Now()
	for _, rw := range writers {
		var delta, total, reconn uint64
		state := "down"
		elapsed := m.rt.Load().progressInterval
		if rw.st != nil {
			state = rw.st.state()
			total = atomic.LoadUint64(&rw.st.total)
			prev := atomic.SwapUint64(&rw.st.prevProg, total)
			if total > prev {
				delta = total - prev
			}
			if !rw.st.prevProgAt.IsZero() {
				if d := now.Sub(rw.st.prevProgAt); d > 0 {
					elapsed = d
				}
			}
			rw.st.prevProgAt = now
			reconn = atomic.LoadUint64(&rw.st.reconn)
		}
		rate := 0.0
		if elapsed > 0 {
			rate = float64(delta) / elapsed.Seconds() / 1024
		}
		logf("[progress] %s/%s total=%s rate=%.1fKB/s state=%s reconnects=%d",
			rw.serial, rw.stream, fmtBytes(total), rate, state, reconn)
	}
}

// ---------------------------------------------------------------------------
// web console (control plane, isolated from the capture path)
// ---------------------------------------------------------------------------

type apiServer struct {
	mgr     *Manager
	store   *configStore
	cfgPath string
	applyMu sync.Mutex
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"ok": false, "error": msg})
}

func (s *apiServer) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleIndex)
	mux.HandleFunc("/api/status", s.handleStatus)
	mux.HandleFunc("/api/config", s.handleConfig)
	mux.HandleFunc("/api/sync", s.handleSync)
	mux.HandleFunc("/api/preset", s.handlePreset)
	mux.HandleFunc("/api/defaults", s.handleDefaults)
	return withRecover(mux)
}

func withRecover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				logf("web: panic on %s %s: %v", r.Method, r.URL.Path, v)
				writeErr(w, http.StatusInternalServerError, "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (s *apiServer) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && r.URL.Path != "/index.html" {
		if r.URL.Path == "/favicon.ico" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(indexHTML)
}

func (s *apiServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	writeJSON(w, http.StatusOK, s.mgr.Status())
}

func (s *apiServer) handleConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, s.store.Current())
	case http.MethodPut, http.MethodPost:
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		var cfg Config
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeErr(w, http.StatusBadRequest, "bad json: "+err.Error())
			return
		}
		s.applyAndSave(w, &cfg)
	default:
		writeErr(w, http.StatusMethodNotAllowed, "GET or PUT only")
	}
}

// applyAndSave validates, persists atomically, then hot-applies the config.
func (s *apiServer) applyAndSave(w http.ResponseWriter, cfg *Config) {
	// Serialise the whole compile -> save -> apply sequence: compiling outside
	// the lock lets two concurrent saves interleave and apply out of order.
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	// out_dir is a prefix: keep the saved file free of the auto timestamp
	cfg.OutDir = normalizeOutPrefix(cfg.OutDir)
	rt, err := s.mgr.Compile(cfg)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.store.Save(cfg); err != nil {
		writeErr(w, http.StatusInternalServerError, "save failed: "+err.Error())
		return
	}
	s.mgr.ApplyConfig(rt)
	logf("config applied: streams=%d aliases=%d whitelist=%d", len(rt.streams), len(rt.aliases), len(rt.serials))
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "config": cfg})
}

// handleDefaults returns the built-in defaults so the UI can show what a
// freshly created config would contain (the form itself always shows the
// values currently stored in adblog.json, i.e. what is really in effect).
func (s *apiServer) handleDefaults(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	d := defaultConfig()
	d.Serials = []string{}
	d.Aliases = map[string]string{}
	writeJSON(w, http.StatusOK, d)
}

func (s *apiServer) handlePreset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	next := cloneConfig(s.store.Current())
	next.Streams = openwrtPreset()
	s.applyAndSave(w, next)
}

func (s *apiServer) handleSync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "synced": s.mgr.SyncAll()})
}

func startHTTPServer(addr string, mgr *Manager, store *configStore, cfgPath string) *http.Server {
	api := &apiServer{mgr: mgr, store: store, cfgPath: cfgPath}
	srv := &http.Server{
		Addr:              addr,
		Handler:           api.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			logf("web: listen %s failed: %v (capture continues)", addr, err)
			return
		}
		logf("web console: http://%s", addr)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logf("web: %v", err)
		}
	}()
	return srv
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

func usage() {
	out := flag.CommandLine.Output()
	fmt.Fprintf(out, "adblog %s - OpenWrt ADB log collector with a built-in web console\n\n", version)
	fmt.Fprint(out, "Zero arguments is the normal way to run it: the config file is loaded (or\n")
	fmt.Fprint(out, "created with OpenWrt defaults) and the web console is started.\n\n")
	fmt.Fprint(out, "Options:\n")
	flag.VisitAll(func(f *flag.Flag) {
		def := ""
		if f.DefValue != "" && f.DefValue != "false" {
			def = fmt.Sprintf(" (default %s)", f.DefValue)
		}
		fmt.Fprintf(out, "  -%s\n        %s%s\n", f.Name, f.Usage, def)
	})
	fmt.Fprint(out, `
Examples:
  adblog                                   # load ./adblog.json, web on 127.0.0.1:8088
  adblog -config D:\adblog\adblog.json     # use another config file
  adblog -http 0.0.0.0:8088                # listen on all interfaces
  adblog -http ""                          # disable the web console (capture only)
  adblog -host-ts                          # add host timestamps for this run

Web API:
  GET  /api/status     dashboard data (devices, streams, rate, errors, goroutines, problems)
  GET  /api/config     current JSON config
  PUT  /api/config     validate + atomic save + hot apply (diff, no full restart)
  POST /api/sync       flush + fsync all active stream files
  POST /api/preset     restore the OpenWrt default stream preset
  GET  /api/defaults   built-in defaults (what a new config file starts with)

Capture layout:
  <out_dir>_<local YYYYMMDD_HHMMSS>/<serial>/<stream>/<stream>_<YYYYMMDD_HHMMSS>_<seq>.log
  out_dir in the config is a prefix (default "log"); the timestamp suffix is
  added automatically on start (and again only when the prefix changes)
`)
}

// version is stamped at build time with -ldflags "-X main.version=v1.0".
var version = "dev"

func main() {
	cfgPath := flag.String("config", "./adblog.json", "path of the JSON config file (created with OpenWrt defaults if missing)")
	httpFlag := flag.String("http", "", `web console listen address; "" disables it (default: value from config, 127.0.0.1:8088)`)
	hostTS := flag.Bool("host-ts", false, "prepend [host timestamp] to every log line (overrides config for this run)")
	flag.Usage = usage
	flag.Parse()

	cfg, created, err := loadOrCreateConfig(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "adblog: "+err.Error())
		os.Exit(1)
	}
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "http":
			cfg.HTTP = *httpFlag
		case "host-ts":
			cfg.HostTS = *hostTS
		}
	})
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	// Closing the console window (Windows) must take the same graceful path as
	// Ctrl+C, otherwise device side commands would be left running.
	exitDone := make(chan struct{})
	installCloseHandler(stop, exitDone)

	cfg.OutDir = normalizeOutPrefix(cfg.OutDir)
	m := newManager(ctx)
	rt, err := m.Compile(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "adblog: config: "+err.Error())
		os.Exit(1)
	}

	if created {
		logf("config: created %s with OpenWrt defaults", *cfgPath)
	} else {
		logf("config: loaded %s", *cfgPath)
	}

	store := newConfigStore(*cfgPath, cfg)
	m.Start(rt)

	var srv *http.Server
	if addr := strings.TrimSpace(cfg.HTTP); addr != "" && addr != "off" {
		srv = startHTTPServer(addr, m, store, *cfgPath)
	} else {
		logf("web console: disabled")
	}

	var desc []string
	for _, rs := range rt.streams {
		desc = append(desc, fmt.Sprintf("%s(%q,timeout=%s)", rs.name, rs.cmd, rs.timeout))
	}
	logf("adblog %s start: server=%s out=%s buf=%d rotate=%dMB max-files=%d sync=%s host_ts=%v markers=%v exec=%v watch=%v streams=[%s]",
		version, rt.server, rt.outDir, rt.bufSize, rt.rotateBytes>>20, rt.maxFiles, rt.syncInterval,
		rt.hostTS, rt.markers, rt.useExec, rt.watch, strings.Join(desc, "; "))

	<-ctx.Done()
	logf("shutdown: signal received, cancelling streams")
	if srv != nil {
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = srv.Shutdown(sctx)
		cancel()
	}
	m.Shutdown()
	logf("shutdown: done")
	close(exitDone)
}
