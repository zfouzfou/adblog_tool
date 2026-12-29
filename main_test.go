package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// in-process ADB server simulator
// ---------------------------------------------------------------------------

type fakeADB struct {
	t         *testing.T
	ln        net.Listener
	addr      string
	mu        sync.Mutex
	devices   map[string]string
	active    map[string]int
	total     map[string]int
	fail      map[string]string
	fails     map[string]int
	watchers  []net.Conn
	watchConn int
	cleanups  int
}

func newFakeADB(t *testing.T) *fakeADB {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	f := &fakeADB{
		t: t, ln: ln, addr: ln.Addr().String(),
		devices: map[string]string{}, active: map[string]int{},
		total: map[string]int{}, fail: map[string]string{}, fails: map[string]int{},
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go f.handle(c)
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return f
}

func writeProto(w io.Writer, s string) error {
	if _, err := fmt.Fprintf(w, "%04x", len(s)); err != nil {
		return err
	}
	_, err := io.WriteString(w, s)
	return err
}

func readProto(r io.Reader) (string, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return "", err
	}
	n, err := strconv.ParseUint(string(hdr[:]), 16, 32)
	if err != nil {
		return "", err
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return "", err
	}
	return string(b), nil
}

func (f *fakeADB) list() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var sb strings.Builder
	for serial, state := range f.devices {
		sb.WriteString(serial + "\t" + state + "\n")
	}
	return sb.String()
}

func (f *fakeADB) setDevice(serial, state string) {
	f.mu.Lock()
	if state == "" {
		delete(f.devices, serial)
	} else {
		f.devices[serial] = state
	}
	f.mu.Unlock()
	f.push()
}

func (f *fakeADB) push() {
	payload := f.list()
	f.mu.Lock()
	ws := append([]net.Conn(nil), f.watchers...)
	f.mu.Unlock()
	for _, c := range ws {
		_ = writeProto(c, payload)
	}
}

func (f *fakeADB) failStream(key, msg string) {
	f.mu.Lock()
	f.fail[key] = msg
	f.mu.Unlock()
}

func (f *fakeADB) watchConnCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.watchConn
}

func (f *fakeADB) failCount(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fails[key]
}

func (f *fakeADB) activeCount(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.active[key]
}

func (f *fakeADB) totalCount(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.total[key]
}

func (f *fakeADB) handle(c net.Conn) {
	defer c.Close()
	for {
		req, err := readProto(c)
		if err != nil {
			return
		}
		switch {
		case req == "host:track-devices":
			if _, err := io.WriteString(c, "OKAY"); err != nil {
				return
			}
			f.mu.Lock()
			f.watchers = append(f.watchers, c)
			f.watchConn++
			f.mu.Unlock()
			_ = writeProto(c, f.list())
			_, _ = io.Copy(io.Discard, c)
			f.mu.Lock()
			for i, w := range f.watchers {
				if w == c {
					f.watchers = append(f.watchers[:i], f.watchers[i+1:]...)
					break
				}
			}
			f.mu.Unlock()
			return
		case req == "host:devices":
			_, _ = io.WriteString(c, "OKAY")
			_ = writeProto(c, f.list())
			return
		case strings.HasPrefix(req, "host:transport:"):
			serial := strings.TrimPrefix(req, "host:transport:")
			f.mu.Lock()
			ok := f.devices[serial] == "device"
			f.mu.Unlock()
			if !ok {
				_, _ = io.WriteString(c, "FAIL")
				_ = writeProto(c, "device '"+serial+"' not found")
				return
			}
			_, _ = io.WriteString(c, "OKAY")
			svc, err := readProto(c)
			if err != nil {
				return
			}
			mode, cmd := "", ""
			switch {
			case strings.HasPrefix(svc, "exec:"):
				mode, cmd = "exec", strings.TrimPrefix(svc, "exec:")
			case strings.HasPrefix(svc, "shell:"):
				mode, cmd = "shell", strings.TrimPrefix(svc, "shell:")
			default:
				_, _ = io.WriteString(c, "FAIL")
				_ = writeProto(c, "unknown service")
				return
			}
			cmd, isCleanup := unwrapStreamCmd(cmd)
			if isCleanup {
				_, _ = io.WriteString(c, "OKAY")
				f.mu.Lock()
				f.cleanups++
				f.mu.Unlock()
				return
			}
			key := mode + "|" + serial + "|" + cmd
			f.mu.Lock()
			msg, bad := f.fail[serial+"|"+cmd]
			f.mu.Unlock()
			if bad {
				f.mu.Lock()
				f.fails[serial+"|"+cmd]++
				f.mu.Unlock()
				_, _ = io.WriteString(c, "FAIL")
				_ = writeProto(c, msg)
				return
			}
			_, _ = io.WriteString(c, "OKAY")
			f.mu.Lock()
			f.active[key]++
			f.total[key]++
			f.mu.Unlock()
			f.stream(c, mode, serial, cmd)
			f.mu.Lock()
			f.active[key]--
			f.mu.Unlock()
			return
		default:
			return
		}
	}
}

// unwrapStreamCmd removes the PID-recording wrapper (wrapStreamCommand) and
// recognizes the cleanup command, so tests keep asserting on the raw cmd.
func unwrapStreamCmd(cmd string) (string, bool) {
	if strings.HasPrefix(cmd, "if [ -s /tmp/adblog_") {
		return "", true
	}
	if !strings.HasPrefix(cmd, "echo $$ >/tmp/adblog_") {
		return cmd, false
	}
	const marker = "exec sh -c '"
	i := strings.Index(cmd, marker)
	if i < 0 {
		return cmd, false
	}
	s := cmd[i+len(marker):]
	s = strings.TrimSuffix(s, "'")
	s = strings.ReplaceAll(s, `'\''`, "'")
	return s, false
}

func (f *fakeADB) cleanupCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cleanups
}

func (f *fakeADB) stream(c net.Conn, mode, serial, cmd string) {
	if strings.HasPrefix(cmd, "sleep") {
		_, _ = io.Copy(io.Discard, c)
		return
	}
	if strings.HasPrefix(cmd, "oneshot") {
		// like "logread" without -f: prints once and exits
		_, _ = io.WriteString(c, "oneshot output line\n")
		return
	}
	eol := "\n"
	if mode == "shell" {
		eol = "\r\n"
	}
	for i := 1; ; i++ {
		line := fmt.Sprintf("01-01 00:00:00.000 %s line=%d%s", serial, i, eol)
		if _, err := io.WriteString(c, line); err != nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

type syncBuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func captureLogs(t *testing.T) *syncBuf {
	t.Helper()
	buf := &syncBuf{}
	logOutMu.Lock()
	old := logOut
	logOut = buf
	logOutMu.Unlock()
	t.Cleanup(func() {
		logOutMu.Lock()
		logOut = old
		logOutMu.Unlock()
	})
	return buf
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

// testConfig builds a fast-ticking config aimed at the fake ADB server.
func testConfig(addr, out string) *Config {
	c := defaultConfig()
	c.Server = addr
	c.OutDir = out
	c.Timeout = "2s"
	c.Sync = "100ms"
	c.Stats = "1h"
	c.Progress = "1h"
	c.BackoffMin = "10ms"
	c.BackoffMax = "40ms"
	c.DialTimeout = "1s"
	c.ExitTimeout = "3s"
	c.Streams = []StreamConfig{
		{Name: "logread", Cmd: "logread -f", Timeout: "2s"},
		{Name: "kmsg", Cmd: "cat /proc/kmsg", Timeout: "0"},
	}
	return c
}

func startTestManager(t *testing.T, cfg *Config) (*Manager, context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	m := newManager(ctx)
	rt, err := m.Compile(cfg)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	m.Start(rt)
	t.Cleanup(func() {
		cancel()
		m.Shutdown()
	})
	return m, ctx, cancel
}

func (m *Manager) deviceCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.active)
}

func (m *Manager) writerCount() int {
	m.writersMu.Lock()
	defer m.writersMu.Unlock()
	return len(m.writers)
}

func readAllFiles(t *testing.T, dir string) string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		return ""
	}
	var sb strings.Builder
	for _, e := range ents {
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err == nil {
			sb.Write(b)
		}
	}
	return sb.String()
}

func testWriter(t *testing.T, cfg *Config, hostTS, markers bool) (*RotatingWriter, string) {
	t.Helper()
	rt, err := compileConfig(cfg, "20260101_000000")
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	rt.hostTS = hostTS
	rt.markers = markers
	rs := &resolvedStream{name: "s", cmd: "c", timeout: time.Second, rotateBytes: 8 << 20, maxFiles: 5}
	m := newManager(context.Background())
	m.rt.Store(rt)
	rw, err := newRotatingWriter(m, "S", rs, rt, nil)
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	return rw, filepath.Join(rt.outDir, "S", "s")
}

// ---------------------------------------------------------------------------
// config tests
// ---------------------------------------------------------------------------

func TestDefaultsAndPreset(t *testing.T) {
	c := defaultConfig()
	wantPreset := [][3]string{
		{"logread", "logread -f", "60s"},
		{"kmsg", "cat /proc/kmsg", "0"},
		{"dmesg", "dmesg", "0"},
		{"meminfo", "cat /proc/meminfo", "0"},
		{"df", "df -Th && mount", "0"},
		{"vendor_info", "cat /etc/vendor_info", "0"},
	}
	if len(c.Streams) != len(wantPreset) {
		t.Fatalf("default streams = %d, want %d", len(c.Streams), len(wantPreset))
	}
	for i, w := range wantPreset {
		if c.Streams[i].Name != w[0] || c.Streams[i].Cmd != w[1] || c.Streams[i].Timeout != w[2] {
			t.Fatalf("preset[%d] = %+v, want %v", i, c.Streams[i], w)
		}
	}
	if !c.HostTS || !c.EventMarkers || !c.Watch || !c.UseExec {
		t.Fatalf("default flags: host_ts=%v markers=%v watch=%v exec=%v", c.HostTS, c.EventMarkers, c.Watch, c.UseExec)
	}
	if c.HTTP != defaultHTTP {
		t.Fatalf("default http = %q", c.HTTP)
	}
	if c.OutDir != "log" {
		t.Fatalf("default out_dir should be the prefix \"log\", got %q", c.OutDir)
	}
	rt, err := compileConfig(c, "20260102_030405")
	if rt.outDir != "log_20260102_030405" {
		t.Fatalf("resolved out_dir = %q", rt.outDir)
	}
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if rt.streamMap["logread"].timeout != 60*time.Second {
		t.Fatalf("logread timeout = %s", rt.streamMap["logread"].timeout)
	}
	if rt.streamMap["kmsg"].timeout != 0 {
		t.Fatalf("kmsg timeout = %s, want 0", rt.streamMap["kmsg"].timeout)
	}
	if c.MaxFiles != 0 || rt.maxFiles != 0 {
		t.Fatalf("max_files default should be unlimited (0), got cfg=%d rt=%d", c.MaxFiles, rt.maxFiles)
	}
	if c.Sync != "20s" || rt.syncInterval != 20*time.Second {
		t.Fatalf("sync default should be 20s, got %q / %s", c.Sync, rt.syncInterval)
	}
	if c.Progress != "10s" || rt.progressInterval != 10*time.Second {
		t.Fatalf("progress default should be 10s, got %q / %s", c.Progress, rt.progressInterval)
	}
}

func TestConfigStoreAtomicLifecycle(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "adblog.json")

	c, created, err := loadOrCreateConfig(path)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if !created {
		t.Fatalf("config should have been created")
	}
	// no temp files left behind
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Fatalf("temp file left behind: %s", e.Name())
		}
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("config not written: %v", err)
	}
	c2, created2, err := loadOrCreateConfig(path)
	if err != nil || created2 {
		t.Fatalf("reload: created=%v err=%v", created2, err)
	}
	if len(c2.Streams) != len(c.Streams) || c2.HostTS != c.HostTS {
		t.Fatalf("reloaded config mismatch: %+v", c2)
	}

	store := newConfigStore(path, c)
	next := cloneConfig(c)
	next.HostTS = false
	next.Aliases = map[string]string{"S1": "board-a"}
	if err := store.Save(next); err != nil {
		t.Fatalf("save: %v", err)
	}
	if store.Current().HostTS {
		t.Fatalf("store current not updated")
	}
	b, _ := os.ReadFile(path)
	if !bytes.Contains(b, []byte(`"host_ts": false`)) || !bytes.Contains(b, []byte(`"board-a"`)) {
		t.Fatalf("saved file missing updates:\n%s", b)
	}

	if err := os.WriteFile(path, []byte("{broken"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadOrCreateConfig(path); err == nil {
		t.Fatalf("broken json should fail")
	}
}

// out_dir is a prefix: the timestamp suffix is appended automatically, empty
// falls back to "log", and a legacy resolved name is stripped back to its prefix.
func TestDefaultOutDir(t *testing.T) {
	c := defaultConfig()
	c.OutDir = ""
	rt, err := compileConfig(c, "20260102_030405")
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if rt.outDir != "log_20260102_030405" {
		t.Fatalf("empty prefix resolved out_dir = %q", rt.outDir)
	}
	c.OutDir = "mylogs"
	rt, err = compileConfig(c, "20260102_030405")
	if err != nil || rt.outDir != "mylogs_20260102_030405" {
		t.Fatalf("prefix mylogs -> %q (%v)", rt.outDir, err)
	}
	c.OutDir = "log_20261229_102510" // written by an older version
	rt, err = compileConfig(c, "20260102_030405")
	if err != nil || rt.outDir != "log_20260102_030405" {
		t.Fatalf("legacy resolved name -> %q (%v)", rt.outDir, err)
	}
	if got := normalizeOutPrefix("logs/"); got != "logs" {
		t.Fatalf("normalizeOutPrefix(logs/) = %q", got)
	}
}

func TestIndexEmbedded(t *testing.T) {
	if len(indexHTML) < 2000 {
		t.Fatalf("index.html not embedded: %d bytes", len(indexHTML))
	}
	for _, want := range []string{`id="btn_sync"`, `id="btn_save"`, `id="btn_fill_defaults"`, "日志输出目录前缀", "每 3 秒自动刷新", "已抓完", "抓取中", "重连中", "interval 重复间隔", "st-interval", "空闲超时", "定时写盘间隔", "立即保存所有LOG", "恢复默认流", "填入内置默认值", "输入框里显示的就是", "无法连接到 adblog 服务", `id="conn_warn"`} {
		if !bytes.Contains(indexHTML, []byte(want)) {
			t.Fatalf("index.html missing %q", want)
		}
	}
	if bytes.Contains(indexHTML, []byte(`colspan="9"`)) || !bytes.Contains(indexHTML, []byte(`colspan="8"`)) {
		t.Fatalf("status placeholder row colspan should be 8")
	}
	for _, gone := range []string{"api/mark", "opMark", "在日志里插入一条标记", "设备状态</th>", "devCaptureLabel"} {
		if bytes.Contains(indexHTML, []byte(gone)) {
			t.Fatalf("index.html still contains removed mark UI %q", gone)
		}
	}
}

func TestCompileValidation(t *testing.T) {
	c := defaultConfig()
	c.Streams = append(c.Streams, StreamConfig{Name: "logread", Cmd: "logread -f", Timeout: "30s"})
	rt, err := compileConfig(c, "20260102_030405")
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if _, ok := rt.streamMap["logread"]; !ok {
		t.Fatalf("missing logread")
	}
	if _, ok := rt.streamMap["logread_2"]; !ok {
		t.Fatalf("duplicate name should become logread_2, got %v", keysOf(rt.streamMap))
	}

	bad := defaultConfig()
	bad.Streams = []StreamConfig{{Name: "x", Cmd: "logread -f", Timeout: "not-a-duration"}}
	if _, err := compileConfig(bad, "s"); err == nil {
		t.Fatalf("bad stream timeout accepted")
	}
	bad2 := defaultConfig()
	bad2.Streams = []StreamConfig{{Name: "x", Cmd: ""}}
	if _, err := compileConfig(bad2, "s"); err == nil {
		t.Fatalf("empty cmd accepted")
	}
	bad3 := defaultConfig()
	bad3.Server = "127.0.0.1" // no port
	if _, err := compileConfig(bad3, "s"); err == nil {
		t.Fatalf("server without port accepted")
	}
	bad4 := defaultConfig()
	bad4.Streams = []StreamConfig{{Name: "x", Cmd: "dmesg", Interval: Interval(-time.Second)}}
	if _, err := compileConfig(bad4, "s"); err == nil {
		t.Fatalf("negative interval accepted")
	}
}

func keysOf(m map[string]*resolvedStream) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

// ---------------------------------------------------------------------------
// writer: host timestamps + markers
// ---------------------------------------------------------------------------

var tsPrefixRe = regexp.MustCompile(`^\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}\] `)

func TestHostTimestampAcrossChunkBoundary(t *testing.T) {
	cfg := testConfig("127.0.0.1:1", t.TempDir())
	rw, dir := testWriter(t, cfg, true, false)
	chunks := [][]byte{
		[]byte("line1\npar"),
		[]byte("tial-line\n"),
		[]byte("line3-no-newline-then"),
		[]byte(" continued\n"),
	}
	for _, c := range chunks {
		if _, err := rw.Write(c); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	rw.Close()

	data := readAllFiles(t, dir)
	lines := strings.Split(strings.TrimSuffix(data, "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("got %d lines, want 3: %q", len(lines), data)
	}
	if !strings.Contains(lines[1], "partial-line") {
		t.Fatalf("line 2 lost content across chunks: %q", lines[1])
	}
	if !strings.Contains(lines[2], "line3-no-newline-then continued") {
		t.Fatalf("line 3 lost content across chunks: %q", lines[2])
	}
	for i, l := range lines {
		if !tsPrefixRe.MatchString(l) {
			t.Fatalf("line %d missing host timestamp prefix: %q", i+1, l)
		}
	}
	// exactly one prefix per line: no mid-line insertion
	for _, l := range lines {
		if strings.Count(l, "] ") > strings.Count(l, "[") {
			t.Fatalf("suspicious extra prefix in %q", l)
		}
		if strings.Contains(l, "par[") || strings.Contains(l, "ial[") {
			t.Fatalf("timestamp inserted inside a line: %q", l)
		}
	}
}

func TestHostTimestampOffByDefault(t *testing.T) {
	cfg := testConfig("127.0.0.1:1", t.TempDir())
	rw, dir := testWriter(t, cfg, false, false)
	_, _ = rw.Write([]byte("raw line\n"))
	rw.Close()
	if data := readAllFiles(t, dir); data != "raw line\n" {
		t.Fatalf("host_ts off should leave bytes untouched: %q", data)
	}
}

func TestEventMarkers(t *testing.T) {
	cfg := testConfig("127.0.0.1:1", t.TempDir())
	rw, dir := testWriter(t, cfg, false, true)
	_, _ = rw.Write([]byte("partial-line-without-newline"))
	rw.EventMarker("DISCONNECTED", "reason=idle timeout after 2s")
	rw.EventMarker("RECONNECTED", "attempt=1")
	rw.EventMarker("FINISHED", "stream=s, cmd=\"c\"")
	rw.Close()

	data := readAllFiles(t, dir)
	if !strings.Contains(data, "partial-line-without-newline\n"+markerPrefix+"[adblog] ") {
		t.Fatalf("marker glued to partial line:\n%s", data)
	}
	if !strings.Contains(data, "DISCONNECTED (reason=idle timeout after 2s) =====") {
		t.Fatalf("missing DISCONNECTED marker:\n%s", data)
	}
	if !strings.Contains(data, "RECONNECTED (attempt=1) =====") {
		t.Fatalf("missing RECONNECTED marker:\n%s", data)
	}
	if !strings.Contains(data, "FINISHED (stream=s, cmd=\"c\") =====") {
		t.Fatalf("missing FINISHED marker:\n%s", data)
	}
	if strings.Contains(data, "[MARK]") {
		t.Fatalf("removed mark feature still emits [MARK]:\n%s", data)
	}
	if !strings.Contains(data, "NEW FILE (stream=s, file=") {
		t.Fatalf("missing NEW FILE marker:\n%s", data)
	}
	// every marker line must be on its own line
	for _, l := range strings.Split(data, "\n") {
		if strings.Contains(l, "=====") && !strings.HasPrefix(l, markerPrefix) {
			t.Fatalf("marker not at line start: %q", l)
		}
	}
}

func TestMarkersDisabled(t *testing.T) {
	cfg := testConfig("127.0.0.1:1", t.TempDir())
	rw, dir := testWriter(t, cfg, false, false)
	_, _ = rw.Write([]byte("a\n"))
	rw.EventMarker("CONNECTED", "stream=s, cmd=\"c\"")
	rw.Close()
	data := readAllFiles(t, dir)
	if strings.Contains(data, "[adblog]") || strings.Contains(data, "=====") {
		t.Fatalf("event marker written while disabled:\n%s", data)
	}
	if !strings.Contains(data, "a\n") {
		t.Fatalf("data lost while markers disabled:\n%s", data)
	}
}

// ---------------------------------------------------------------------------
// lifecycle + hot reload
// ---------------------------------------------------------------------------

func TestDeviceLifecycle(t *testing.T) {
	f := newFakeADB(t)
	cfg := testConfig(f.addr, t.TempDir())
	m, _, _ := startTestManager(t, cfg)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })

	f.setDevice("DEV_A", "device")
	waitFor(t, "2 streams up", func() bool {
		return f.activeCount("exec|DEV_A|logread -f") == 1 && f.activeCount("exec|DEV_A|cat /proc/kmsg") == 1
	})
	for i := 0; i < 3; i++ {
		f.push()
	}
	time.Sleep(150 * time.Millisecond)
	if got := f.totalCount("exec|DEV_A|logread -f"); got != 1 {
		t.Fatalf("duplicate push spawned extra streams: total=%d", got)
	}

	f.setDevice("DEV_A", "")
	waitFor(t, "device retired", func() bool { return m.deviceCount() == 0 })
	waitFor(t, "writers closed", func() bool { return m.writerCount() == 0 })

	// offline devices are not started
	f.setDevice("DEV_B", "offline")
	time.Sleep(150 * time.Millisecond)
	if m.deviceCount() != 0 {
		t.Fatalf("offline device was started")
	}

	f.setDevice("DEV_A", "device")
	waitFor(t, "replug", func() bool {
		return f.activeCount("exec|DEV_A|logread -f") == 1
	})
}

func TestStreamFaultIsolation(t *testing.T) {
	f := newFakeADB(t)
	cfg := testConfig(f.addr, t.TempDir())
	f.failStream("DEV_X|cat /proc/kmsg", "always:permission denied")
	startTestManager(t, cfg)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })

	f.setDevice("DEV_X", "device")
	waitFor(t, "logread up", func() bool { return f.activeCount("exec|DEV_X|logread -f") == 1 })
	waitFor(t, "kmsg retried", func() bool { return f.failCount("DEV_X|cat /proc/kmsg") >= 2 })
	if got := f.activeCount("exec|DEV_X|cat /proc/kmsg"); got != 0 {
		t.Fatalf("failing stream should stay down, active=%d", got)
	}
	if got := f.totalCount("exec|DEV_X|logread -f"); got != 1 {
		t.Fatalf("healthy stream reconnected %d times", got-1)
	}
}

// Changing one stream must restart only that stream; global knobs go live.
func TestHotReloadPrecise(t *testing.T) {
	f := newFakeADB(t)
	out := t.TempDir()
	cfg := testConfig(f.addr, out)
	m, _, _ := startTestManager(t, cfg)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })
	f.setDevice("DEV_A", "device")
	waitFor(t, "both streams", func() bool {
		return f.activeCount("exec|DEV_A|logread -f") == 1 && f.activeCount("exec|DEV_A|cat /proc/kmsg") == 1
	})
	time.Sleep(120 * time.Millisecond)

	// 1) change only kmsg timeout, plus toggles that must not reconnect
	next := cloneConfig(cfg)
	next.HostTS = true
	next.RotateMB = 9
	next.MaxFiles = 4
	next.Sync = "150ms"
	next.Streams[1].Timeout = "3s"
	rt, err := m.Compile(next)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	m.ApplyConfig(rt)

	waitFor(t, "kmsg restarted", func() bool { return f.totalCount("exec|DEV_A|cat /proc/kmsg") == 2 })
	time.Sleep(200 * time.Millisecond)
	if got := f.totalCount("exec|DEV_A|logread -f"); got != 1 {
		t.Fatalf("unchanged logread stream reconnected: total=%d", got)
	}

	// 2) global-only change: no stream may reconnect
	next2 := cloneConfig(next)
	next2.RotateMB = 12
	next2.MaxFiles = 6
	next2.HostTS = false
	rt2, err := m.Compile(next2)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	m.ApplyConfig(rt2)
	time.Sleep(250 * time.Millisecond)
	if f.totalCount("exec|DEV_A|logread -f") != 1 || f.totalCount("exec|DEV_A|cat /proc/kmsg") != 2 {
		t.Fatalf("global-only change reconnected streams: logread=%d kmsg=%d",
			f.totalCount("exec|DEV_A|logread -f"), f.totalCount("exec|DEV_A|cat /proc/kmsg"))
	}

	// 3) add a stream + remove one
	next3 := cloneConfig(next2)
	next3.Streams = []StreamConfig{
		{Name: "logread", Cmd: "logread -f", Timeout: "2s"},
		{Name: "extra", Cmd: "cat /proc/uptime", Timeout: "0"},
	}
	rt3, err := m.Compile(next3)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	m.ApplyConfig(rt3)
	waitFor(t, "new stream started", func() bool { return f.activeCount("exec|DEV_A|cat /proc/uptime") == 1 })
	waitFor(t, "removed stream down", func() bool { return f.activeCount("exec|DEV_A|cat /proc/kmsg") == 0 })
	time.Sleep(150 * time.Millisecond)
	if got := f.totalCount("exec|DEV_A|logread -f"); got != 1 {
		t.Fatalf("logread reconnected on unrelated add/remove: total=%d", got)
	}
}

func TestWhitelistAndAlias(t *testing.T) {
	f := newFakeADB(t)
	cfg := testConfig(f.addr, t.TempDir())
	cfg.Serials = []string{"DEV_W"}
	cfg.Aliases = map[string]string{"DEV_W": "board-a"}
	m, _, _ := startTestManager(t, cfg)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })

	f.setDevice("DEV_Z", "device")
	time.Sleep(200 * time.Millisecond)
	if f.totalCount("exec|DEV_Z|logread -f") != 0 {
		t.Fatalf("non whitelisted device captured")
	}
	f.setDevice("DEV_W", "device")
	waitFor(t, "whitelisted device captured", func() bool {
		return f.activeCount("exec|DEV_W|logread -f") == 1
	})
	st := m.Status()
	found := false
	for _, d := range st.Devices {
		if d.Serial == "DEV_W" && d.Alias == "board-a" && d.Managed {
			found = true
		}
	}
	if !found {
		t.Fatalf("alias/managed missing in status: %+v", st.Devices)
	}
}

// ---------------------------------------------------------------------------
// web API
// ---------------------------------------------------------------------------

func newTestAPI(t *testing.T, f *fakeADB) (*httptest.Server, *configStore, *Manager, *Config) {
	t.Helper()
	out := t.TempDir()
	cfg := testConfig(f.addr, out)
	path := filepath.Join(out, "adblog.json")
	if err := writeConfigAtomic(path, cfg); err != nil {
		t.Fatalf("write config: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := newManager(ctx)
	rt, err := m.Compile(cfg)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	m.Start(rt)
	t.Cleanup(func() { cancel(); m.Shutdown() })
	store := newConfigStore(path, cfg)
	api := &apiServer{mgr: m, store: store, cfgPath: path}
	srv := httptest.NewServer(api.routes())
	t.Cleanup(srv.Close)
	return srv, store, m, cfg
}

func httpJSON(t *testing.T, method, url string, body any) (int, map[string]any) {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, rd)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out
}

func TestAPIStatusSyncMark(t *testing.T) {
	f := newFakeADB(t)
	srv, _, m, _ := newTestAPI(t, f)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })
	f.setDevice("DEV_A", "device")
	waitFor(t, "streams", func() bool { return f.activeCount("exec|DEV_A|logread -f") == 1 })

	// index page is served from the embedded file
	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatalf("index: %v", err)
	}
	page, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Contains(page, []byte("<title>adblog")) {
		t.Fatalf("index page not served")
	}

	// status
	code, _ := httpJSON(t, http.MethodGet, srv.URL+"/api/status", nil)
	if code != 200 {
		t.Fatalf("status code %d", code)
	}
	var st statusResp
	req, _ := http.Get(srv.URL + "/api/status")
	_ = json.NewDecoder(req.Body).Decode(&st)
	req.Body.Close()
	if st.Goroutines < 5 {
		t.Fatalf("goroutines = %d", st.Goroutines)
	}
	var dev *apiDevice
	for i := range st.Devices {
		if st.Devices[i].Serial == "DEV_A" {
			dev = &st.Devices[i]
		}
	}
	if dev == nil || !dev.Managed || len(dev.Streams) != 2 {
		t.Fatalf("device missing in status: %+v", st.Devices)
	}
	names := []string{dev.Streams[0].Name, dev.Streams[1].Name}
	if names[0] != "kmsg" || names[1] != "logread" {
		t.Fatalf("streams not sorted: %v", names)
	}
	for _, s := range dev.Streams {
		if s.State != "up" {
			t.Fatalf("stream %s state=%s", s.Name, s.State)
		}
		if s.Cmd == "" || s.File == "" || s.Path == "" {
			t.Fatalf("stream %s missing cmd/file/path: %+v", s.Name, s)
		}
		if outDir := m.Status().OutDir; !strings.HasPrefix(s.Path, outDir) {
			t.Fatalf("stream %s path %q not under out_dir %q", s.Name, s.Path, outDir)
		}
	}

	// sync
	code, out := httpJSON(t, http.MethodPost, srv.URL+"/api/sync", nil)
	if code != 200 || out["synced"].(float64) != 2 {
		t.Fatalf("sync: %d %v", code, out)
	}

	// built-in defaults endpoint: UI uses it to fill a fresh set of defaults
	code, def := httpJSON(t, http.MethodGet, srv.URL+"/api/defaults", nil)
	if code != 200 {
		t.Fatalf("defaults code %d", code)
	}
	if def["sync"] != "20s" || def["progress"] != "10s" || def["max_files"].(float64) != 0 {
		t.Fatalf("defaults mismatch: sync=%v progress=%v max_files=%v", def["sync"], def["progress"], def["max_files"])
	}
	if def["out_dir"] != "log" {
		t.Fatalf("defaults out_dir should be the prefix \"log\", got %v", def["out_dir"])
	}
	if code, _ := httpJSON(t, http.MethodPost, srv.URL+"/api/defaults", nil); code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /api/defaults should be 405, got %d", code)
	}

	// the removed mark endpoint must be gone
	if code, _ := httpJSON(t, http.MethodPost, srv.URL+"/api/mark", map[string]string{"note": "x"}); code != http.StatusNotFound {
		t.Fatalf("/api/mark should be 404, got %d", code)
	}
	_ = m
}

func TestAPIConfigRoundTripAndHotApply(t *testing.T) {
	f := newFakeADB(t)
	srv, store, m, cfg := newTestAPI(t, f)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })
	f.setDevice("DEV_A", "device")
	waitFor(t, "streams", func() bool { return f.activeCount("exec|DEV_A|logread -f") == 1 })

	// GET config
	code, body := httpJSON(t, http.MethodGet, srv.URL+"/api/config", nil)
	if code != 200 || body["server"] != f.addr {
		t.Fatalf("get config: %d %v", code, body["server"])
	}

	// invalid config is rejected and nothing is saved
	bad := cloneConfig(cfg)
	bad.Streams = []StreamConfig{{Name: "x", Cmd: "logread -f", Timeout: "oops"}}
	code, out := httpJSON(t, http.MethodPut, srv.URL+"/api/config", bad)
	if code != http.StatusBadRequest {
		t.Fatalf("bad config accepted: %d %v", code, out)
	}
	if store.Current().Streams[0].Timeout != "2s" {
		t.Fatalf("store mutated by failed PUT")
	}

	// valid config: alias + host_ts + rotate change, no stream restart
	next := cloneConfig(cfg)
	next.Aliases = map[string]string{"DEV_A": "cpe-01"}
	next.HostTS = true
	next.RotateMB = 7
	code, out = httpJSON(t, http.MethodPut, srv.URL+"/api/config", next)
	if code != 200 || out["ok"] != true {
		t.Fatalf("put config: %d %v", code, out)
	}
	if !store.Current().HostTS {
		t.Fatalf("store not updated")
	}
	raw, _ := os.ReadFile(store.path)
	if !bytes.Contains(raw, []byte(`"cpe-01"`)) || !bytes.Contains(raw, []byte(`"host_ts": true`)) {
		t.Fatalf("config file not persisted:\n%s", raw)
	}
	time.Sleep(250 * time.Millisecond)
	if got := f.totalCount("exec|DEV_A|logread -f"); got != 1 {
		t.Fatalf("stream reconnected on alias/host_ts/rotate change: %d", got)
	}
	st := m.Status()
	if !st.HostTS {
		t.Fatalf("runtime host_ts not applied")
	}
	if len(st.Devices) == 0 || st.Devices[0].Alias != "cpe-01" {
		t.Fatalf("alias not applied: %+v", st.Devices)
	}

	// preset endpoint restores logread + kmsg
	code, out = httpJSON(t, http.MethodPost, srv.URL+"/api/preset", nil)
	if code != 200 || out["ok"] != true {
		t.Fatalf("preset: %d %v", code, out)
	}
	cur := store.Current()
	if len(cur.Streams) != 6 || cur.Streams[0].Name != "logread" || cur.Streams[0].Timeout != "60s" ||
		cur.Streams[1].Name != "kmsg" || cur.Streams[1].Timeout != "0" ||
		cur.Streams[4].Cmd != "df -Th && mount" || cur.Streams[5].Cmd != "cat /etc/vendor_info" {
		t.Fatalf("preset streams: %+v", cur.Streams)
	}

	// empty out_dir on PUT is materialised into log_<timestamp> and saved.
	// Do it with no device attached so the relative path is never created here.
	f.setDevice("DEV_A", "")
	waitFor(t, "device retired", func() bool { return m.deviceCount() == 0 && m.writerCount() == 0 })
	next2 := cloneConfig(cfg)
	next2.OutDir = ""
	code, out = httpJSON(t, http.MethodPut, srv.URL+"/api/config", next2)
	if code != 200 || out["ok"] != true {
		t.Fatalf("put empty out_dir: %d %v", code, out)
	}
	if got := store.Current().OutDir; got != "log" {
		t.Fatalf("empty out_dir should normalise to the prefix \"log\", got %q", got)
	}

	// method checks
	if code, _ := httpJSON(t, http.MethodGet, srv.URL+"/api/sync", nil); code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /api/sync should be 405, got %d", code)
	}
}

// ---------------------------------------------------------------------------
// misc regression tests
// ---------------------------------------------------------------------------

// A stream with interval set must re-run a non-blocking command periodically
// and stay "up" (never done) while doing so.
func TestIntervalStreamRepeats(t *testing.T) {
	f := newFakeADB(t)
	cfg := testConfig(f.addr, t.TempDir())
	cfg.Streams = []StreamConfig{{Name: "poll", Cmd: "oneshot", Timeout: "2s", Interval: Interval(150 * time.Millisecond)}}
	m, _, _ := startTestManager(t, cfg)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })
	f.setDevice("DEV_I", "device")
	waitFor(t, "poll ran 3 times", func() bool { return f.totalCount("exec|DEV_I|oneshot") >= 3 })

	st := m.Status()
	var got *apiStream
	for i := range st.Devices {
		if st.Devices[i].Serial != "DEV_I" {
			continue
		}
		for j := range st.Devices[i].Streams {
			if st.Devices[i].Streams[j].Name == "poll" {
				got = &st.Devices[i].Streams[j]
			}
		}
	}
	if got == nil {
		t.Fatalf("poll stream missing in status: %+v", st.Devices)
	}
	if got.State != "up" || got.Interval < 0.14 || got.Interval > 0.16 {
		t.Fatalf("interval stream state=%q interval=%v, want up/0.15", got.State, got.Interval)
	}
	// rate must not explode: roughly one run per interval
	time.Sleep(300 * time.Millisecond)
	if n := f.totalCount("exec|DEV_I|oneshot"); n < 3 || n > 12 {
		t.Fatalf("unexpected run count %d for 150ms interval", n)
	}
	if got.TotalBytes == 0 {
		t.Fatalf("interval stream produced no output")
	}

	// clearing the interval turns it back into a one-shot stream
	next := cloneConfig(cfg)
	next.Streams[0].Interval = 0
	m.ApplyConfig(applyCfg(t, m, next))
	waitFor(t, "poll becomes done", func() bool {
		s := m.Status()
		for _, d := range s.Devices {
			for _, x := range d.Streams {
				if x.Name == "poll" {
					return x.State == "done"
				}
			}
		}
		return false
	})
}

// interval is persisted as seconds with 0 = no repeat; the decoder also accepts
// legacy string forms ("" / "10s" / "10").
func TestIntervalJSON(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
		ok   bool
	}{
		{`0`, 0, true},
		{`10`, 10 * time.Second, true},
		{`1.5`, 1500 * time.Millisecond, true},
		{`""`, 0, true},
		{`"10"`, 10 * time.Second, true},
		{`"150ms"`, 150 * time.Millisecond, true},
		{`null`, 0, true},
		{`-1`, 0, false},
		{`"oops"`, 0, false},
	}
	for _, c := range cases {
		var sc StreamConfig
		src := `{"name":"x","cmd":"dmesg","interval":` + c.in + `}`
		err := json.Unmarshal([]byte(src), &sc)
		if c.ok && err != nil {
			t.Fatalf("%s: unexpected error %v", c.in, err)
		}
		if !c.ok {
			if err == nil {
				t.Fatalf("%s: expected an error", c.in)
			}
			continue
		}
		if got := time.Duration(sc.Interval); got != c.want {
			t.Fatalf("%s: got %v want %v", c.in, got, c.want)
		}
	}
	for _, c := range []struct {
		d    time.Duration
		want string
	}{{0, "0"}, {10 * time.Second, "10"}, {1500 * time.Millisecond, "1.5"}} {
		b, err := json.Marshal(StreamConfig{Name: "x", Cmd: "c", Interval: Interval(c.d)})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if !bytes.Contains(b, []byte(`"interval":`+c.want+`,`)) {
			t.Fatalf("marshal %v -> %s, want interval:%s (number)", c.d, b, c.want)
		}
	}
	// default config must carry interval 0 for every stream
	b, _ := json.Marshal(defaultConfig())
	var back Config
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatalf("round trip: %v", err)
	}
	for _, s := range back.Streams {
		if s.Interval != 0 {
			t.Fatalf("stream %s default interval = %v", s.Name, s.Interval)
		}
	}
}

// Readiness diagnostics: every missing prerequisite must surface an actionable
// problem in /api/status (and be absent once healthy).
func TestStatusProblems(t *testing.T) {
	// 1) adb server unreachable
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	dead := ln.Addr().String()
	_ = ln.Close()
	cfgDead := testConfig(dead, t.TempDir())
	cfgDead.Streams = []StreamConfig{{Name: "logread", Cmd: "logread -f", Timeout: "2s"}}
	// the dial timeout must be short so the test finishes quickly
	cfgDead.DialTimeout = "100ms"
	md, _, _ := startTestManager(t, cfgDead)
	waitFor(t, "adb_server_unreachable problem", func() bool {
		for _, pr := range md.Status().Problems {
			if pr.Code == "adb_server_unreachable" && strings.Contains(pr.Text, "adb start-server") && pr.Level == "error" {
				return true
			}
		}
		return false
	})

	// 2) adb binary missing while auto_restart is on
	cfgBin := testConfig(dead, t.TempDir())
	cfgBin.Streams = []StreamConfig{{Name: "logread", Cmd: "logread -f", Timeout: "2s"}}
	cfgBin.DialTimeout = "100ms"
	cfgBin.AutoRestart = true
	cfgBin.RestartThreshold = 1
	cfgBin.RestartCooldown = "1s"
	cfgBin.AdbPath = "/nonexistent/adb-for-test"
	mb, _, _ := startTestManager(t, cfgBin)
	waitFor(t, "adb_binary_missing problem", func() bool {
		for _, pr := range mb.Status().Problems {
			if pr.Code == "adb_binary_missing" && strings.Contains(pr.Text, "adb-for-test") {
				return true
			}
		}
		return false
	})

	// 3) fake adb: no device, unauthorized device, whitelist exclusion, healthy
	f := newFakeADB(t)
	cfg := testConfig(f.addr, t.TempDir())
	cfg.Serials = []string{"DEV_W"}
	m, _, _ := startTestManager(t, cfg)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })
	waitFor(t, "no_devices problem", func() bool {
		for _, pr := range m.Status().Problems {
			if pr.Code == "no_devices" {
				return true
			}
		}
		return false
	})
	f.setDevice("DEV_U", "unauthorized")
	waitFor(t, "unauthorized hint", func() bool {
		for _, pr := range m.Status().Problems {
			if pr.Code == "device_not_ready" && strings.Contains(pr.Text, "unauthorized") && strings.Contains(pr.Text, "DEV_U") {
				return true
			}
		}
		return false
	})
	f.setDevice("DEV_U", "device")
	waitFor(t, "whitelist exclusion hint", func() bool {
		for _, pr := range m.Status().Problems {
			if pr.Code == "whitelist_excludes_device" && strings.Contains(pr.Text, "DEV_U") {
				return true
			}
		}
		return false
	})
	// whitelist the device: it gets captured and all problems disappear
	next := cloneConfig(cfg)
	next.Serials = []string{"DEV_U"}
	m.ApplyConfig(applyCfg(t, m, next))
	waitFor(t, "captured and healthy", func() bool {
		st := m.Status()
		if len(st.Problems) != 0 {
			return false
		}
		for _, d := range st.Devices {
			if d.Serial == "DEV_U" && d.Managed {
				return true
			}
		}
		return false
	})
}

// The device side command is wrapped so its PID is recorded, and a cleanup
// command is sent whenever a stream stops (device offline, stream removed,
// shutdown) so no orphan logread/log process is left behind.
func TestDeviceProcWrapAndCleanup(t *testing.T) {
	if got, want := wrapStreamCommand("logread", "logread -f"),
		"echo $$ >/tmp/adblog_logread.pid 2>/dev/null; exec sh -c 'logread -f'"; got != want {
		t.Fatalf("wrapStreamCommand = %q, want %q", got, want)
	}
	// single quotes inside the command must be escaped, not break the wrapper
	got := wrapStreamCommand("x", "echo it's ok")
	if got != `echo $$ >/tmp/adblog_x.pid 2>/dev/null; exec sh -c 'echo it'\''s ok'` {
		t.Fatalf("quote escaping broken: %q", got)
	}
	if c := cleanupStreamCommand("logread"); !strings.Contains(c, "/tmp/adblog_logread.pid") || !strings.Contains(c, "kill") || !strings.Contains(c, "rm -f") {
		t.Fatalf("cleanup command = %q", c)
	}

	f := newFakeADB(t)
	cfg := testConfig(f.addr, t.TempDir())
	m, _, cancel := startTestManager(t, cfg)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })
	f.setDevice("DEV_P", "device")
	waitFor(t, "logstream running", func() bool { return f.totalCount("exec|DEV_P|logread -f") == 1 })
	before := f.cleanupCount()

	// stream removed by a config save -> cleanup must be sent
	next := cloneConfig(cfg)
	next.Streams = []StreamConfig{{Name: "kmsg", Cmd: "cat /proc/kmsg", Timeout: "0"}}
	m.ApplyConfig(applyCfg(t, m, next))
	waitFor(t, "cleanup on stream removal", func() bool { return f.cleanupCount() > before })

	// graceful shutdown (Ctrl+C / console close) -> cleanup for the remaining stream
	before = f.cleanupCount()
	cancel()
	waitFor(t, "cleanup on shutdown", func() bool { return f.cleanupCount() > before })
}

// Turning auto_restart on from the web console must work without restarting
// the process: the restarter goroutine is always running and only noteDialFail
// consults the live config.
func TestAutoRestartHotEnable(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	dead := ln.Addr().String()
	_ = ln.Close()

	dir := t.TempDir()
	script := filepath.Join(dir, "adb.sh")
	marker := filepath.Join(dir, "started.log")
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho \"$@\" >> \""+marker+"\"\n"), 0o755); err != nil {
		t.Fatalf("script: %v", err)
	}

	cfg := testConfig(dead, t.TempDir())
	cfg.AutoRestart = false
	cfg.AdbPath = script
	cfg.RestartThreshold = 1
	cfg.RestartCooldown = "1s"
	cfg.Streams = []StreamConfig{{Name: "logread", Cmd: "logread -f", Timeout: "2s"}}
	m, _, _ := startTestManager(t, cfg)

	// with the flag off nothing may be started
	time.Sleep(250 * time.Millisecond)
	if _, err := os.Stat(marker); err == nil {
		t.Fatalf("adb start-server ran while auto_restart was off")
	}

	// flip it on through the config hot path
	next := cloneConfig(cfg)
	next.AutoRestart = true
	m.ApplyConfig(applyCfg(t, m, next))
	waitFor(t, "adb start-server invoked after hot enable", func() bool {
		b, err := os.ReadFile(marker)
		return err == nil && strings.Contains(string(b), "start-server")
	})
}

// Changing out_dir must move every stream to the new directory (restart only
// once, and the new files land under <new_out>/<serial>/<stream>/).
func TestOutDirChangeRestartsStreams(t *testing.T) {
	f := newFakeADB(t)
	prefix1 := t.TempDir()
	cfg := testConfig(f.addr, prefix1)
	m, _, _ := startTestManager(t, cfg)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })
	f.setDevice("DEV_D", "device")
	waitFor(t, "streams up", func() bool {
		return f.activeCount("exec|DEV_D|logread -f") == 1 && f.activeCount("exec|DEV_D|cat /proc/kmsg") == 1
	})
	dir1 := m.Status().OutDir
	if !strings.HasPrefix(dir1, prefix1+"_") {
		t.Fatalf("resolved out_dir %q should be <prefix>_<timestamp>", dir1)
	}
	waitFor(t, "files in dir1", func() bool {
		ents, _ := os.ReadDir(filepath.Join(dir1, "DEV_D", "logread"))
		return len(ents) == 1
	})
	// re-saving with the same prefix must NOT move the directory nor restart
	m.ApplyConfig(applyCfg(t, m, cloneConfig(cfg)))
	time.Sleep(200 * time.Millisecond)
	if got := m.Status().OutDir; got != dir1 {
		t.Fatalf("same prefix moved out_dir: %q -> %q", dir1, got)
	}
	if f.totalCount("exec|DEV_D|logread -f") != 1 {
		t.Fatalf("same-prefix save restarted the stream")
	}

	prefix2 := t.TempDir()
	next := cloneConfig(cfg)
	next.OutDir = prefix2
	m.ApplyConfig(applyCfg(t, m, next))
	dir2 := m.Status().OutDir
	if !strings.HasPrefix(dir2, prefix2+"_") || dir2 == dir1 {
		t.Fatalf("new prefix gave out_dir %q (old %q)", dir2, dir1)
	}
	waitFor(t, "streams restarted", func() bool {
		return f.totalCount("exec|DEV_D|logread -f") == 2 && f.totalCount("exec|DEV_D|cat /proc/kmsg") == 2
	})
	waitFor(t, "files in dir2", func() bool {
		ents, _ := os.ReadDir(filepath.Join(dir2, "DEV_D", "logread"))
		return len(ents) == 1
	})
	// status must point at the new directory
	waitFor(t, "status path updated", func() bool {
		st := m.Status()
		for _, d := range st.Devices {
			for _, s := range d.Streams {
				if s.Name == "logread" {
					return strings.HasPrefix(s.Path, dir2)
				}
			}
		}
		return false
	})
}

// A command that exits on its own must run once, not loop forever.
func TestOneShotCommandFinishes(t *testing.T) {
	f := newFakeADB(t)
	cfg := testConfig(f.addr, t.TempDir())
	cfg.Streams = []StreamConfig{
		{Name: "once", Cmd: "oneshot", Timeout: "2s"},
		{Name: "logread", Cmd: "logread -f", Timeout: "2s"},
	}
	m, _, _ := startTestManager(t, cfg)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })
	f.setDevice("DEV_O", "device")
	waitFor(t, "oneshot ran once", func() bool { return f.totalCount("exec|DEV_O|oneshot") == 1 })
	time.Sleep(400 * time.Millisecond)
	if got := f.totalCount("exec|DEV_O|oneshot"); got != 1 {
		t.Fatalf("one-shot command re-executed: total=%d", got)
	}
	st := m.Status()
	var once *apiStream
	for i := range st.Devices {
		if st.Devices[i].Serial != "DEV_O" {
			continue
		}
		for j := range st.Devices[i].Streams {
			if st.Devices[i].Streams[j].Name == "once" {
				once = &st.Devices[i].Streams[j]
			}
		}
	}
	if once == nil || once.State != "done" {
		t.Fatalf("one-shot stream state = %+v, want done", once)
	}
	if once.TotalBytes == 0 {
		t.Fatalf("one-shot output not written")
	}
	// the long running stream must be unaffected
	if got := f.activeCount("exec|DEV_O|logread -f"); got != 1 {
		t.Fatalf("logread stream disturbed by finished stream: active=%d", got)
	}

	// saving the config again re-arms the finished stream exactly once
	next := cloneConfig(cfg)
	m.ApplyConfig(applyCfg(t, m, next))
	waitFor(t, "oneshot re-armed once", func() bool { return f.totalCount("exec|DEV_O|oneshot") == 2 })
	time.Sleep(400 * time.Millisecond)
	if got := f.totalCount("exec|DEV_O|oneshot"); got != 2 {
		t.Fatalf("one-shot command looped after re-arm: total=%d", got)
	}
}

// applyCfg compiles through the manager so the auto timestamp of out_dir is
// kept unless the prefix itself changed.
func applyCfg(t *testing.T, m *Manager, cfg *Config) *runtimeConfig {
	t.Helper()
	rt, err := m.Compile(cfg)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	return rt
}

func TestNoGoroutineLeakAcrossLifecycle(t *testing.T) {
	f := newFakeADB(t)
	base := runtime.NumGoroutine()
	cfg := testConfig(f.addr, t.TempDir())
	m, _, _ := startTestManager(t, cfg)
	waitFor(t, "watcher", func() bool { return f.watchConnCount() >= 1 })
	for i := 0; i < 10; i++ {
		f.setDevice("DEV_A", "device")
		waitFor(t, "online", func() bool { return m.deviceCount() == 1 && m.writerCount() == 2 })
		f.setDevice("DEV_A", "")
		waitFor(t, "offline", func() bool { return m.deviceCount() == 0 && m.writerCount() == 0 })
	}
	_ = atomic.LoadInt64(&m.dialFail)
	if runtime.NumGoroutine() > base+8 {
		t.Fatalf("goroutine growth: base=%d now=%d", base, runtime.NumGoroutine())
	}
}

func TestWatcherNotBoundByStreamTimeout(t *testing.T) {
	f := newFakeADB(t)
	cfg := testConfig(f.addr, t.TempDir())
	cfg.Timeout = "120ms"
	cfg.Streams = []StreamConfig{{Name: "logread", Cmd: "logread -f", Timeout: "120ms"}}
	startTestManager(t, cfg)
	waitFor(t, "watcher connected", func() bool { return f.watchConnCount() == 1 })
	time.Sleep(500 * time.Millisecond)
	if n := f.watchConnCount(); n != 1 {
		t.Fatalf("watcher reconnected on idle: %d handshakes", n)
	}
}
