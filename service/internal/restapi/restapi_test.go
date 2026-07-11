package restapi

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/labstack/echo/v4"

	restgen "github.com/obad2015/careers-challenge-streaming-backend/service/gen/rest"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/engine"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/metrics"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/wal"
)

// newTestServer wires a real Engine + WAL (against a temp dir) behind the
// router generated from api/openapi.yaml, so these tests exercise the same
// routing and parameter binding as production.
func newTestServer(t *testing.T) (*httptest.Server, *Server) {
	t.Helper()

	dir := t.TempDir()

	serviceMetrics := metrics.New()

	eventEngine := engine.New(serviceMetrics)
	if err := eventEngine.Alarms.OpenLog(dir + "/alarms.jsonl"); err != nil {
		t.Fatalf("OpenLog: %v", err)
	}

	eventLog, err := wal.Open(dir+"/wal", time.Hour, time.Hour)
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}

	serviceMetrics.SetQueueDepthFunc(func() int64 { return eventEngine.QueueDepth() })
	serviceMetrics.SetWALSegmentFunc(func() int64 { return eventLog.SegmentCount() })
	eventEngine.Start()

	server := New(eventEngine, eventLog, serviceMetrics)

	router := echo.New()
	router.HideBanner = true
	restgen.RegisterHandlers(router, server)

	ts := httptest.NewServer(router)

	t.Cleanup(func() {
		ts.Close()
		eventEngine.Stop()
		eventLog.Close()
		_ = eventEngine.Alarms.Close()
	})

	return ts, server
}

func postEvent(t *testing.T, ts *httptest.Server, body string) *http.Response {
	t.Helper()

	resp, err := http.Post(ts.URL+"/events", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST /events: %v", err)
	}

	return resp
}

func getJSON(t *testing.T, url string) (int, map[string]any) {
	t.Helper()

	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}

	defer resp.Body.Close()

	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode body from %s: %v", url, err)
	}

	return resp.StatusCode, body
}

func TestIngest_ValidationTable(t *testing.T) {
	ts, _ := newTestServer(t)

	// Timestamps must be relative to "now": the service rejects anything
	// more than 1h in the past, so a hardcoded historical date would flake
	// as soon as it aged past that window.
	nowTS := time.Now().UTC().Format("2006-01-02T15:04:05.000Z")

	tests := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{"valid heartbeat", fmt.Sprintf(`{"device_id":"d1","room_id":"r1","type":"heartbeat","ts":"%s"}`, nowTS), http.StatusAccepted},
		{"valid fall_warn", fmt.Sprintf(`{"device_id":"d1","room_id":"r1","type":"fall_warn","ts":"%s","confidence":0.9}`, nowTS), http.StatusAccepted},
		{"malformed json", `{"device_id":`, http.StatusBadRequest},
		{"missing device_id", fmt.Sprintf(`{"room_id":"r1","type":"heartbeat","ts":"%s"}`, nowTS), http.StatusBadRequest},
		{"unknown type", fmt.Sprintf(`{"device_id":"d1","room_id":"r1","type":"nope","ts":"%s"}`, nowTS), http.StatusBadRequest},
		{"bad ts", `{"device_id":"d1","room_id":"r1","type":"heartbeat","ts":"nope"}`, http.StatusBadRequest},
		{"missing type field", fmt.Sprintf(`{"device_id":"d1","room_id":"r1","type":"motion","ts":"%s"}`, nowTS), http.StatusBadRequest},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := postEvent(t, ts, tc.body)
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				b, err := io.ReadAll(resp.Body)
				if err != nil {
					t.Fatalf("status = %d, want %d (and body was unreadable: %v)", resp.StatusCode, tc.wantStatus, err)
				}

				t.Fatalf("status = %d, want %d (body=%s)", resp.StatusCode, tc.wantStatus, b)
			}
		})
	}
}

func TestEndToEnd_HealthOccupancyAlarms(t *testing.T) {
	ts, _ := newTestServer(t)

	now := time.Now().UTC()
	fmtTS := func(d time.Duration) string {
		return now.Add(d).Format("2006-01-02T15:04:05.000Z")
	}

	// A couple of heartbeats for dev_1.
	for _, off := range []time.Duration{-2 * time.Second, -1 * time.Second, 0} {
		body := fmt.Sprintf(`{"device_id":"dev_1","room_id":"room_1","type":"heartbeat","ts":"%s"}`, fmtTS(off))
		resp := postEvent(t, ts, body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("heartbeat post status = %d", resp.StatusCode)
		}
	}

	// A presence event putting room_1 in occupied state.
	presenceBody := fmt.Sprintf(`{"device_id":"dev_1","room_id":"room_1","type":"presence","ts":"%s","in_room":true}`, fmtTS(-1*time.Second))
	resp := postEvent(t, ts, presenceBody)
	resp.Body.Close()

	// A fall_warn, sent 3 times (jitter) with identical ts/confidence.
	fallTS := fmtTS(0)
	for i := 0; i < 3; i++ {
		body := fmt.Sprintf(`{"device_id":"dev_1","room_id":"room_1","type":"fall_warn","ts":"%s","confidence":0.9}`, fallTS)
		resp := postEvent(t, ts, body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("fall_warn post status = %d", resp.StatusCode)
		}
	}

	// Give shard workers a moment to process (async pipeline).
	waitFor(t, func() bool {
		_, body := getJSON(t, ts.URL+"/devices/dev_1/health")
		return body["last_heartbeat_ts"] != nil
	})

	status, health := getJSON(t, ts.URL+"/devices/dev_1/health")
	if status != http.StatusOK {
		t.Fatalf("health status = %d", status)
	}

	if health["last_heartbeat_ts"] == nil {
		t.Errorf("expected non-nil last_heartbeat_ts")
	}

	status, occ := getJSON(t, ts.URL+"/rooms/room_1/occupancy?window=5m")
	if status != http.StatusOK {
		t.Fatalf("occupancy status = %d", status)
	}

	if occ["in_room"] != true {
		t.Errorf("in_room = %v, want true", occ["in_room"])
	}

	waitFor(t, func() bool {
		_, body := getJSON(t, ts.URL+"/alarms?since=0")

		return len(alarmsIn(t, body)) == 1
	})

	status, alarmsBody := getJSON(t, ts.URL+"/alarms?since=0")
	if status != http.StatusOK {
		t.Fatalf("alarms status = %d", status)
	}

	alarms := alarmsIn(t, alarmsBody)
	if len(alarms) != 1 {
		t.Fatalf("expected exactly 1 deduplicated alarm, got %d: %+v", len(alarms), alarms)
	}

	// Unknown device / room return zeroed shapes, not errors.
	status, unknownHealth := getJSON(t, ts.URL+"/devices/does_not_exist/health")
	if status != http.StatusOK || unknownHealth["last_heartbeat_ts"] != nil {
		t.Errorf("unknown device health = %v (status %d)", unknownHealth, status)
	}

	status, unknownOcc := getJSON(t, ts.URL+"/rooms/does_not_exist/occupancy")
	if status != http.StatusOK || unknownOcc["in_room"] != false {
		t.Errorf("unknown room occupancy = %v (status %d)", unknownOcc, status)
	}
}

func TestAlarmsSinceFiltering(t *testing.T) {
	ts, _ := newTestServer(t)
	now := time.Now().UTC()

	body := fmt.Sprintf(`{"device_id":"dev_9","room_id":"room_9","type":"fall_warn","ts":"%s","confidence":0.8}`,
		now.Format("2006-01-02T15:04:05.000Z"))
	resp := postEvent(t, ts, body)
	resp.Body.Close()

	waitFor(t, func() bool {
		_, b := getJSON(t, ts.URL+"/alarms?since=0")

		return len(alarmsIn(t, b)) == 1
	})

	future := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)

	tests := []struct {
		name      string
		since     string
		wantCount int
	}{
		{name: "since=0 returns all alarms", since: "0", wantCount: 1},
		{name: "since a far-future epoch returns none", since: future, wantCount: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, b := getJSON(t, ts.URL+"/alarms?since="+tc.since)
			if got := len(alarmsIn(t, b)); got != tc.wantCount {
				t.Fatalf("since=%s alarm count = %d, want %d (body=%v)", tc.since, got, tc.wantCount, b["alarms"])
			}
		})
	}
}

// alarmsIn pulls the "alarms" array out of a decoded /alarms response,
// failing the test if it is not the shape the endpoint promises.
func alarmsIn(t *testing.T, body map[string]any) []any {
	t.Helper()

	alarms, ok := body["alarms"].([]any)
	if !ok {
		t.Fatalf(`response has no "alarms" array: %+v`, body)
	}

	return alarms
}

func TestSSE_SubscribeAndResume(t *testing.T) {
	ts, _ := newTestServer(t)

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/alarms/stream", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}

	client := &http.Client{}

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET /alarms/stream: %v", err)
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}

	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q", ct)
	}

	now := time.Now().UTC()
	body := fmt.Sprintf(`{"device_id":"dev_5","room_id":"room_5","type":"fall_warn","ts":"%s","confidence":0.88}`,
		now.Format("2006-01-02T15:04:05.000Z"))
	p := postEvent(t, ts, body)
	p.Body.Close()

	id, data := readOneSSEEvent(t, resp.Body, 3*time.Second)
	if id == "" {
		t.Fatalf("expected an SSE event with an id")
	}

	var alarm engine.Alarm
	if err := json.Unmarshal([]byte(data), &alarm); err != nil {
		t.Fatalf("unmarshal alarm data: %v", err)
	}

	if alarm.DeviceID != "dev_5" {
		t.Fatalf("alarm.DeviceID = %q", alarm.DeviceID)
	}

	resp.Body.Close()

	// Resume via Last-Event-ID=0: should replay the alarm we already got.
	req2, err := http.NewRequest(http.MethodGet, ts.URL+"/alarms/stream", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}

	req2.Header.Set("Last-Event-ID", "0")
	// Use a short-lived client so the request completes once we've read data.
	resp2, err := client.Do(req2)
	if err != nil {
		t.Fatalf("resume GET: %v", err)
	}
	defer resp2.Body.Close()

	id2, data2 := readOneSSEEvent(t, resp2.Body, 3*time.Second)
	if id2 != id {
		t.Fatalf("resumed event id = %q, want replay of %q", id2, id)
	}

	if data2 != data {
		t.Fatalf("resumed event data mismatch")
	}
}

// readOneSSEEvent reads lines from an SSE body until it has a complete
// "id: ...\ndata: ...\n\n" event or the timeout elapses.
func readOneSSEEvent(t *testing.T, r io.Reader, timeout time.Duration) (id string, data string) {
	t.Helper()
	type result struct {
		id, data string
	}
	ch := make(chan result, 1)

	go func() {
		scanner := bufio.NewScanner(r)
		var curID, curData string

		for scanner.Scan() {
			line := scanner.Text()

			switch {
			case strings.HasPrefix(line, "id: "):
				curID = strings.TrimPrefix(line, "id: ")
			case strings.HasPrefix(line, "data: "):
				curData = strings.TrimPrefix(line, "data: ")
			case line == "" && curID != "":
				ch <- result{curID, curData}
				return
			}
		}
	}()
	select {
	case r := <-ch:
		return r.id, r.data
	case <-time.After(timeout):
		return "", ""
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	if !cond() {
		t.Fatalf("condition not met within timeout")
	}
}
