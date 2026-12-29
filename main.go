package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	maxRequestSize = 1 << 20
	maxHistorySize = 2000
)

type sample struct {
	Device     string    `json:"device"`
	Group      string    `json:"group"`
	Tag        string    `json:"tag"`
	Value      any       `json:"value"`
	Quality    string    `json:"quality,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
	ReceivedAt time.Time `json:"received_at"`
}

type persistedState struct {
	History       []sample `json:"history"`
	TotalMessages uint64   `json:"total_messages"`
	TotalPoints   uint64   `json:"total_points"`
}

type telemetryStore struct {
	mu    sync.RWMutex
	path  string
	state persistedState
}

func newTelemetryStore(path string) (*telemetryStore, error) {
	store := &telemetryStore{path: path}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return store, nil
		}
		return nil, fmt.Errorf("read telemetry store: %w", err)
	}
	if err := json.Unmarshal(data, &store.state); err != nil {
		return nil, fmt.Errorf("decode telemetry store %q: %w", path, err)
	}
	if len(store.state.History) > maxHistorySize {
		store.state.History = store.state.History[len(store.state.History)-maxHistorySize:]
	}
	return store, nil
}

func (s *telemetryStore) ingest(samples []sample) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	next := persistedState{
		History:       append(append([]sample(nil), s.state.History...), samples...),
		TotalMessages: s.state.TotalMessages + 1,
		TotalPoints:   s.state.TotalPoints + uint64(len(samples)),
	}
	if len(next.History) > maxHistorySize {
		next.History = next.History[len(next.History)-maxHistorySize:]
	}
	if err := s.save(next); err != nil {
		return err
	}
	s.state = next
	return nil
}

func (s *telemetryStore) save(state persistedState) error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0755); err != nil {
		return fmt.Errorf("create telemetry store directory: %w", err)
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("encode telemetry store: %w", err)
	}
	if err := os.WriteFile(s.path, data, 0600); err != nil {
		return fmt.Errorf("write telemetry store: %w", err)
	}
	return nil
}

func (s *telemetryStore) overview() (map[string]any, []sample) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	latestByKey := make(map[string]sample)
	devices := make(map[string]struct{})
	for _, item := range s.state.History {
		key := item.Device + "\x00" + item.Group + "\x00" + item.Tag
		if previous, ok := latestByKey[key]; !ok || item.ReceivedAt.After(previous.ReceivedAt) {
			latestByKey[key] = item
		}
	}
	latest := make([]sample, 0, len(latestByKey))
	for _, item := range latestByKey {
		latest = append(latest, item)
		devices[item.Device] = struct{}{}
	}
	sort.Slice(latest, func(i, j int) bool {
		return latest[i].ReceivedAt.After(latest[j].ReceivedAt)
	})

	return map[string]any{
		"device_count":   len(devices),
		"tag_count":      len(latest),
		"total_messages": s.state.TotalMessages,
		"total_points":   s.state.TotalPoints,
		"latest_samples": latest,
	}, latest
}

type inputTag struct {
	Name    string          `json:"name"`
	Tag     string          `json:"tag"`
	Value   json.RawMessage `json:"value"`
	Quality string          `json:"quality"`
}

func parseIngestPayload(data []byte, receivedAt time.Time) ([]sample, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var payload json.RawMessage
	if err := decoder.Decode(&payload); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, errors.New("request must contain exactly one JSON value")
	}

	var entries []json.RawMessage
	if len(payload) > 0 && payload[0] == '[' {
		if err := json.Unmarshal(payload, &entries); err != nil {
			return nil, fmt.Errorf("invalid telemetry array: %w", err)
		}
	} else {
		entries = []json.RawMessage{payload}
	}

	var samples []sample
	for _, entry := range entries {
		parsed, err := parseEntry(entry, receivedAt)
		if err != nil {
			return nil, err
		}
		samples = append(samples, parsed...)
	}
	if len(samples) == 0 {
		return nil, errors.New("payload must include at least one tag value")
	}
	return samples, nil
}

func parseEntry(data json.RawMessage, receivedAt time.Time) ([]sample, error) {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(data, &object); err != nil || object == nil {
		return nil, errors.New("each telemetry entry must be a JSON object")
	}

	device := firstString(object, "device", "node_name", "node", "source")
	if device == "" {
		device = "default"
	}
	group := firstString(object, "group", "group_name")
	if group == "" {
		group = "default"
	}
	timestamp := receivedAt
	if raw := object["timestamp"]; len(raw) > 0 && string(raw) != "null" {
		parsed, err := parseTimestamp(raw)
		if err != nil {
			return nil, err
		}
		timestamp = parsed
	}

	var result []sample
	if rawValues := object["values"]; len(rawValues) > 0 {
		var values map[string]json.RawMessage
		if err := json.Unmarshal(rawValues, &values); err != nil {
			return nil, errors.New("values must be an object mapping tag names to values")
		}
		for tag, raw := range values {
			value, quality, err := parseTagValue(raw, "")
			if err != nil {
				return nil, fmt.Errorf("tag %q: %w", tag, err)
			}
			result = append(result, sample{Device: device, Group: group, Tag: tag, Value: value, Quality: quality, Timestamp: timestamp, ReceivedAt: receivedAt})
		}
	}
	if rawTags := object["tags"]; len(rawTags) > 0 {
		var tags []inputTag
		if err := json.Unmarshal(rawTags, &tags); err != nil {
			return nil, errors.New("tags must be an array of tag objects")
		}
		for _, tag := range tags {
			name := tag.Name
			if name == "" {
				name = tag.Tag
			}
			if name == "" || len(tag.Value) == 0 {
				return nil, errors.New("each tag must include a name and value")
			}
			value, quality, err := parseTagValue(tag.Value, tag.Quality)
			if err != nil {
				return nil, fmt.Errorf("tag %q: %w", name, err)
			}
			result = append(result, sample{Device: device, Group: group, Tag: name, Value: value, Quality: quality, Timestamp: timestamp, ReceivedAt: receivedAt})
		}
	}
	if len(result) == 0 {
		return nil, errors.New("entry must include a values object or tags array")
	}
	return result, nil
}

func firstString(object map[string]json.RawMessage, keys ...string) string {
	for _, key := range keys {
		var value string
		if json.Unmarshal(object[key], &value) == nil && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func parseTagValue(raw json.RawMessage, quality string) (any, string, error) {
	var object map[string]json.RawMessage
	if len(raw) > 0 && raw[0] == '{' && json.Unmarshal(raw, &object) == nil {
		if nested, ok := object["value"]; ok {
			raw = nested
		}
		if quality == "" {
			quality = firstString(object, "quality", "status")
		}
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return nil, "", fmt.Errorf("invalid value: %w", err)
	}
	return value, quality, nil
}

func parseTimestamp(raw json.RawMessage) (time.Time, error) {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		timestamp, err := time.Parse(time.RFC3339Nano, text)
		if err != nil {
			return time.Time{}, fmt.Errorf("timestamp must be RFC3339 or Unix time: %w", err)
		}
		return timestamp, nil
	}

	var number json.Number
	if err := json.Unmarshal(raw, &number); err != nil {
		return time.Time{}, errors.New("timestamp must be RFC3339 or Unix time")
	}
	value, err := strconv.ParseFloat(number.String(), 64)
	if err != nil {
		return time.Time{}, errors.New("timestamp must be a valid Unix timestamp")
	}
	if value > 1e12 || value < -1e12 {
		value /= 1000
	}
	seconds, fraction := mathModf(value)
	return time.Unix(seconds, fraction).UTC(), nil
}

func mathModf(value float64) (int64, int64) {
	seconds := int64(value)
	nanoseconds := int64((value - float64(seconds)) * float64(time.Second))
	return seconds, nanoseconds
}

type application struct {
	store       *telemetryStore
	ingestToken string
}

func (a *application) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/health", a.handleHealth)
	mux.HandleFunc("/api/overview", a.handleOverview)
	mux.HandleFunc("/api/samples", a.handleSamples)
	mux.HandleFunc("/api/ingest", a.handleIngest)
	mux.HandleFunc("/platform", a.handleDashboard)
	mux.HandleFunc("/", handleAppleGame)
	return mux
}

func (a *application) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *application) handleOverview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	overview, _ := a.store.overview()
	writeJSON(w, http.StatusOK, overview)
}

func (a *application) handleSamples(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	_, samples := a.store.overview()
	limit := 100
	if value := r.URL.Query().Get("limit"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 1 || parsed > maxHistorySize {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and 2000")
			return
		}
		limit = parsed
	}
	if len(samples) > limit {
		samples = samples[:limit]
	}
	writeJSON(w, http.StatusOK, map[string]any{"samples": samples})
}

func (a *application) handleIngest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if a.ingestToken != "" && r.Header.Get("Authorization") != "Bearer "+a.ingestToken {
		writeError(w, http.StatusUnauthorized, "valid bearer token required")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestSize)
	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "request body could not be read or exceeds 1 MiB")
		return
	}
	samples, err := parseIngestPayload(data, time.Now().UTC())
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := a.store.ingest(samples); err != nil {
		log.Printf("persist telemetry: %v", err)
		writeError(w, http.StatusInternalServerError, "telemetry could not be persisted")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"accepted": len(samples)})
}

func (a *application) handleDashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/platform" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = io.WriteString(w, dashboardHTML)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("write JSON response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	host := os.Getenv("HOST")
	if host == "" {
		host = "0.0.0.0"
	}
	dataFile := os.Getenv("DATA_FILE")
	if dataFile == "" {
		dataFile = filepath.Join("data", "telemetry.json")
	}

	store, err := newTelemetryStore(dataFile)
	if err != nil {
		log.Fatal(err)
	}
	app := &application{store: store, ingestToken: os.Getenv("INGEST_TOKEN")}
	server := &http.Server{
		Addr:              host + ":" + port,
		Handler:           app.routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("数据采集平台已启动: http://%s", server.Addr)
	log.Printf("NeuronEX 数据接入地址: http://%s/api/ingest", server.Addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

const dashboardHTML = `<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="theme-color" content="#0b1424">
  <title>边缘数据采集平台</title>
  <style>
    :root{color-scheme:dark;--bg:#0b1424;--panel:#111e31;--line:#22344b;--muted:#8292a8;--text:#edf4fb;--mint:#56e0b0;--blue:#6daaff}
    *{box-sizing:border-box}body{margin:0;background:radial-gradient(ellipse at 80% -20%,#16304c 0,transparent 44%),var(--bg);color:var(--text);font:14px/1.5 Inter,"Microsoft YaHei",sans-serif}
    .wrap{max-width:1240px;margin:0 auto;padding:34px 28px 60px}.top{display:flex;justify-content:space-between;align-items:center;margin-bottom:34px}.brand{display:flex;align-items:center;gap:14px}.mark{width:42px;height:42px;border:1px solid #34615e;border-radius:13px;display:grid;place-items:center;color:var(--mint);background:#102c31;font-size:20px}.eyebrow{color:var(--mint);font-size:11px;font-weight:700;letter-spacing:.15em;text-transform:uppercase}.title{font-size:21px;font-weight:650;letter-spacing:.01em}.status{display:flex;align-items:center;gap:9px;border:1px solid var(--line);border-radius:30px;padding:8px 13px;color:#a7b7c9;background:#111c2c;font-size:12px}.dot{width:8px;height:8px;background:var(--mint);border-radius:50%;box-shadow:0 0 12px #56e0b088}.status.error .dot{background:#fa7180;box-shadow:0 0 12px #fa718088}
    .intro{margin-bottom:23px}.intro h1{font-size:27px;letter-spacing:-.03em;margin:0 0 7px}.intro p{color:var(--muted);margin:0}.grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:15px}.card,.panel{border:1px solid var(--line);border-radius:13px;background:linear-gradient(145deg,#142238,#101b2c);box-shadow:0 12px 35px #00000012}.card{padding:19px 20px;min-height:120px}.card-top{display:flex;justify-content:space-between;color:#a6b5c8;font-size:12px}.icon{color:var(--blue);font-size:16px}.number{font-size:31px;font-weight:650;letter-spacing:-.04em;margin-top:15px}.unit{color:var(--muted);font-size:12px;margin-left:7px;font-weight:400;letter-spacing:0}.content{display:grid;grid-template-columns:minmax(0,1.65fr) minmax(270px,.8fr);gap:16px;margin-top:18px}.panel-head{display:flex;justify-content:space-between;align-items:center;padding:18px 20px;border-bottom:1px solid var(--line)}.panel-head h2{font-size:14px;margin:0;font-weight:600}.sub{color:var(--muted);font-size:11px}.table-wrap{overflow:auto}table{width:100%;border-collapse:collapse;white-space:nowrap}th{text-align:left;color:#8192a8;font-weight:500;font-size:11px;padding:12px 19px;border-bottom:1px solid #1c2c40}td{padding:13px 19px;border-bottom:1px solid #1b2a3c;color:#dce6f1;font-size:12px}tbody tr:last-child td{border-bottom:0}.value{color:var(--mint);font-family:ui-monospace,Consolas,monospace}.device{display:flex;align-items:center;gap:8px}.device-dot{width:6px;height:6px;border-radius:50%;background:var(--blue)}.empty{padding:45px 18px;text-align:center;color:var(--muted)}.empty strong{display:block;color:#d7e2ef;font-size:13px;margin-bottom:6px}.guide{padding:19px 20px}.guide h2{font-size:14px;margin:0 0 5px}.guide p{color:var(--muted);font-size:12px;margin:0 0 15px}.endpoint{display:flex;align-items:center;gap:9px;background:#0a1422;border:1px solid #23364d;border-radius:8px;padding:10px;font:11px ui-monospace,Consolas,monospace;overflow-wrap:anywhere}.method{color:#071a16;background:var(--mint);border-radius:4px;padding:3px 6px;font-size:9px;font-weight:800}.guide pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#0a1422;border:1px solid #23364d;border-radius:8px;padding:12px;color:#b7c8db;font:11px/1.65 ui-monospace,Consolas,monospace;margin:10px 0}.guide .note{margin:12px 0 0;color:#8395aa;font-size:11px}.foot{margin-top:24px;color:#61738a;font-size:11px;display:flex;justify-content:space-between}
    @media(max-width:800px){.grid{grid-template-columns:repeat(2,minmax(0,1fr))}.content{grid-template-columns:1fr}.wrap{padding:24px 16px 40px}}@media(max-width:480px){.wrap{padding:19px 12px}.intro h1{font-size:23px}.top{align-items:flex-start}.grid{gap:9px}.card{padding:15px;min-height:105px}.number{font-size:26px}.panel-head{padding:15px}.foot{display:block}.foot span{display:block;margin-top:5px}}
  </style>
</head>
<body>
  <main class="wrap">
    <header class="top">
      <div class="brand"><div class="mark">⌁</div><div><div class="eyebrow">INDUSTRIAL EDGE</div><div class="title">边缘数据采集平台</div></div></div>
      <div class="status" id="connection"><span class="dot"></span><span id="connectionText">正在连接</span></div>
    </header>
    <section class="intro"><h1>实时采集总览</h1><p>集中查看 NeuronEX 边缘网关上报的设备与测点数据。</p></section>
    <section class="grid" aria-label="采集统计">
      <article class="card"><div class="card-top"><span>在线设备</span><span class="icon">◈</span></div><div class="number" id="deviceCount">—<span class="unit">台</span></div></article>
      <article class="card"><div class="card-top"><span>实时测点</span><span class="icon">⌘</span></div><div class="number" id="tagCount">—<span class="unit">个</span></div></article>
      <article class="card"><div class="card-top"><span>累计采集点数</span><span class="icon">↗</span></div><div class="number" id="totalPoints">—<span class="unit">条</span></div></article>
      <article class="card"><div class="card-top"><span>数据批次</span><span class="icon">◷</span></div><div class="number" id="totalMessages">—<span class="unit">批</span></div></article>
    </section>
    <section class="content">
      <article class="panel">
        <div class="panel-head"><h2>最新测点数据</h2><span class="sub" id="updatedAt">每 5 秒刷新</span></div>
        <div class="table-wrap"><table><thead><tr><th>设备 / 节点</th><th>测点</th><th>当前值</th><th>质量</th><th>采集时间</th></tr></thead><tbody id="samples"><tr><td colspan="5"><div class="empty">等待数据接入…</div></td></tr></tbody></table></div>
      </article>
      <aside class="panel">
        <div class="panel-head"><h2>接入 NeuronEX</h2><span class="sub">HTTP 推送</span></div>
        <div class="guide">
          <p>在 NeuronEX 中创建 HTTP 北向应用，将数据推送至此接入地址。</p>
          <div class="endpoint"><span class="method">POST</span><span id="endpoint"></span></div>
          <pre>{
  "node_name": "line-1",
  "group_name": "plc",
  "timestamp": "2026-12-29T10:30:00Z",
  "values": {
    "temperature": 26.8,
    "pressure": {"value": 1.02, "quality": "good"}
  }
}</pre>
          <p class="note">也支持 tags 数组格式。设置 INGEST_TOKEN 后，请求需携带 Authorization: Bearer &lt;token&gt;。数据保存在本地 data/telemetry.json。</p>
        </div>
      </aside>
    </section>
    <footer class="foot"><span>NeuronEX 数据接入 · 最近 2,000 条历史记录</span><span>数据仅在收到网关上报后显示</span></footer>
  </main>
  <script>
    const number = (id, value, unit) => { document.getElementById(id).innerHTML = Number(value || 0).toLocaleString() + '<span class="unit">' + unit + '</span>'; };
    const escapeHTML = value => String(value).replace(/[&<>"']/g, char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]));
    async function refresh() {
      const connection = document.getElementById('connection');
      try {
        const response = await fetch('/api/overview');
        if (!response.ok) throw new Error('HTTP ' + response.status);
        const data = await response.json();
        number('deviceCount', data.device_count, '台');
        number('tagCount', data.tag_count, '个');
        number('totalPoints', data.total_points, '条');
        number('totalMessages', data.total_messages, '批');
        const rows = data.latest_samples || [];
        document.getElementById('samples').innerHTML = rows.length ? rows.slice(0, 100).map(item =>
          '<tr><td><span class="device"><span class="device-dot"></span>' + escapeHTML(item.device) + ' / ' + escapeHTML(item.group) +
          '</span></td><td>' + escapeHTML(item.tag) + '</td><td class="value">' + escapeHTML(JSON.stringify(item.value)) +
          '</td><td>' + escapeHTML(item.quality || '—') + '</td><td>' + escapeHTML(new Date(item.timestamp).toLocaleString()) + '</td></tr>'
        ).join('') : '<tr><td colspan="5"><div class="empty"><strong>暂无采集数据</strong>请先在 NeuronEX 配置 HTTP 北向应用并发送测点数据。</div></td></tr>';
        connection.classList.remove('error');
        document.getElementById('connectionText').textContent = '平台运行正常';
        document.getElementById('updatedAt').textContent = '更新于 ' + new Date().toLocaleTimeString();
      } catch (error) {
        connection.classList.add('error');
        document.getElementById('connectionText').textContent = '平台连接失败';
        document.getElementById('updatedAt').textContent = error.message;
      }
    }
    document.getElementById('endpoint').textContent = location.origin + '/api/ingest';
    refresh();
    setInterval(refresh, 5000);
  </script>
</body>
</html>`
