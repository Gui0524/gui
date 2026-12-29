package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseIngestPayload(t *testing.T) {
	receivedAt := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	payload := []byte(`{
		"node_name": "line-1",
		"group_name": "plc",
		"timestamp": "2026-12-29T09:59:00Z",
		"values": {
			"temperature": 26.8,
			"pressure": {"value": 1.02, "quality": "good"}
		},
		"tags": [{"name": "running", "value": true}]
	}`)

	samples, err := parseIngestPayload(payload, receivedAt)
	if err != nil {
		t.Fatalf("parseIngestPayload() error = %v", err)
	}
	if len(samples) != 3 {
		t.Fatalf("got %d samples, want 3", len(samples))
	}
	if samples[0].Device != "line-1" || samples[0].Group != "plc" || samples[0].Tag != "temperature" {
		t.Fatalf("unexpected sample identity: %+v", samples[0])
	}
	if samples[1].Quality != "good" || samples[1].Value != json.Number("1.02") {
		t.Fatalf("nested tag value was not parsed: %+v", samples[1])
	}
	if !samples[0].Timestamp.Equal(time.Date(2026, 12, 29, 9, 59, 0, 0, time.UTC)) {
		t.Fatalf("unexpected sample timestamp: %s", samples[0].Timestamp)
	}
}

func TestParseIngestPayloadRejectsMalformedInput(t *testing.T) {
	receivedAt := time.Now()
	for _, payload := range []string{
		`{"values":{}}`,
		`{"values":{"temperature":1},"timestamp":"not-a-time"}`,
		`{"values":{"temperature":1}} {}`,
		`{"tags":[{"value":1}]}`,
	} {
		t.Run(payload, func(t *testing.T) {
			if _, err := parseIngestPayload([]byte(payload), receivedAt); err == nil {
				t.Fatal("parseIngestPayload() succeeded, want error")
			}
		})
	}
}

func TestTelemetryStorePersistsAndReportsLatest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "telemetry.json")
	store, err := newTelemetryStore(path)
	if err != nil {
		t.Fatalf("newTelemetryStore() error = %v", err)
	}
	now := time.Now().UTC()
	if err := store.ingest([]sample{
		{Device: "line-1", Group: "plc", Tag: "temperature", Value: 20, Timestamp: now, ReceivedAt: now},
		{Device: "line-1", Group: "plc", Tag: "pressure", Value: 1, Timestamp: now, ReceivedAt: now},
	}); err != nil {
		t.Fatalf("ingest() error = %v", err)
	}
	later := now.Add(time.Second)
	if err := store.ingest([]sample{
		{Device: "line-1", Group: "plc", Tag: "temperature", Value: 21, Timestamp: later, ReceivedAt: later},
	}); err != nil {
		t.Fatalf("ingest() second batch error = %v", err)
	}

	reloaded, err := newTelemetryStore(path)
	if err != nil {
		t.Fatalf("reloading store: %v", err)
	}
	overview, samples := reloaded.overview()
	if overview["device_count"] != 1 || overview["tag_count"] != 2 || overview["total_messages"] != uint64(2) || overview["total_points"] != uint64(3) {
		t.Fatalf("unexpected overview: %+v", overview)
	}
	if len(samples) != 2 || samples[0].Tag != "temperature" || samples[0].Value != float64(21) {
		t.Fatalf("unexpected latest samples after reload: %+v", samples)
	}
}

func TestIngestHandlerRequiresConfiguredToken(t *testing.T) {
	app := &application{store: &telemetryStore{path: filepath.Join(t.TempDir(), "data.json")}, ingestToken: "secret"}
	request := httptest.NewRequest(http.MethodPost, "/api/ingest", strings.NewReader(`{"values":{"temperature":1}}`))
	response := httptest.NewRecorder()

	app.handleIngest(response, request)

	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusUnauthorized)
	}
}

func TestGameAndCollectionDashboardRoutes(t *testing.T) {
	handler := (&application{}).routes()
	for _, test := range []struct {
		path    string
		content string
	}{
		{path: "/", content: "苹果旋风削切"},
		{path: "/play?variety=green", content: "苹果旋风削切"},
		{path: "/platform", content: "实时采集总览"},
	} {
		request := httptest.NewRequest(http.MethodGet, test.path, nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want %d", test.path, response.Code, http.StatusOK)
		}
		if !strings.Contains(response.Body.String(), test.content) {
			t.Fatalf("GET %s body does not contain %q", test.path, test.content)
		}
	}
	gameResponse := httptest.NewRecorder()
	handler.ServeHTTP(gameResponse, httptest.NewRequest(http.MethodGet, "/", nil))
	gameHTML := gameResponse.Body.String()
	if !strings.Contains(gameHTML, "开始削切") || !strings.Contains(gameHTML, "完成削切") || !strings.Contains(gameHTML, "再来一局") {
		t.Fatal("game page should expose the cutting, completion, and replay stages")
	}
	if !strings.Contains(gameHTML, "0.1 cm") || !strings.Contains(gameHTML, "3.3 cm") {
		t.Fatal("game page is missing the thin-slice safety rule or spiral length formula")
	}
	if !strings.Contains(gameHTML, "2 · 成品") || !strings.Contains(gameHTML, "localStorage") {
		t.Fatal("game page should move directly to the product stage and persist browser records")
	}
	if strings.Contains(gameHTML, "炸制") || strings.Contains(gameHTML, "6000") {
		t.Fatal("game page should not include a frying stage or timer")
	}
	if !strings.Contains(gameHTML, `id="stageCanvas"`) || !strings.Contains(gameHTML, "createRenderer") {
		t.Fatal("game page should render the apple with a 3D canvas")
	}
	if !strings.Contains(gameHTML, "pinch") && !strings.Contains(gameHTML, "productScale") {
		t.Fatal("game page should support pinch-to-zoom on the finished product")
	}
	if !strings.Contains(gameHTML, "/play?variety=") {
		t.Fatal("apple selection should navigate to the separate peeling page")
	}
	if strings.Contains(gameHTML, `id="holdButton"`) {
		t.Fatal("game page should not have a separate hold button")
	}
}
