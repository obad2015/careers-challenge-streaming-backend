package restapi

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/labstack/echo/v4"

	restgen "github.com/obad2015/careers-challenge-streaming-backend/service/gen/rest"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/engine"
)

const (
	sseSubscriberBuffer = 256

	// sseKeepaliveInterval keeps idle proxies from reaping a stream that has
	// had no alarms.
	sseKeepaliveInterval = 15 * time.Second

	// nanosPerSecond converts the float epoch-seconds accepted by ?since= into
	// the nanoseconds time.Unix wants.
	nanosPerSecond = 1e9
)

// ListAlarms returns deduplicated alarms, optionally filtered by ?since=.
func (s *Server) ListAlarms(c echo.Context, params restgen.ListAlarmsParams) error {
	since := ""
	if params.Since != nil {
		since = *params.Since
	}

	alarms := s.engine.Alarms.Since(parseSince(since))

	list := restgen.AlarmList{Alarms: make([]restgen.Alarm, len(alarms))}
	for i, alarm := range alarms {
		list.Alarms[i] = toRESTAlarm(alarm)
	}

	return c.JSON(http.StatusOK, list)
}

// StreamAlarms is the SSE feed. Alarms are broadcast straight from the ingest
// path into a per-subscriber buffered channel, so a slow subscriber never
// blocks ingest; if its buffer overflows, only that subscriber is dropped.
func (s *Server) StreamAlarms(c echo.Context, params restgen.StreamAlarmsParams) error {
	sinceID := resumeFrom(params)

	response := c.Response()
	response.Header().Set(echo.HeaderContentType, "text/event-stream")
	response.Header().Set("Cache-Control", "no-cache")
	response.Header().Set(echo.HeaderConnection, "keep-alive")
	response.WriteHeader(http.StatusOK)
	response.Flush()

	// Subscribe takes the snapshot and registers the channel under one lock, so
	// replaying the snapshot first and then reading the channel leaves neither
	// a gap nor a duplicate.
	subID, live, snapshot := s.engine.Alarms.Subscribe(sinceID, sseSubscriberBuffer)
	defer s.engine.Alarms.Unsubscribe(subID)

	s.metrics.SSESubscriberDelta(1)
	defer s.metrics.SSESubscriberDelta(-1)

	slog.Info("sse subscriber connected", "since_id", sinceID)
	defer slog.Info("sse subscriber disconnected", "since_id", sinceID)

	for _, alarm := range snapshot {
		if err := writeSSE(response, alarm); err != nil {
			return nil
		}
	}

	response.Flush()

	keepalive := time.NewTicker(sseKeepaliveInterval)
	defer keepalive.Stop()

	// Every exit here is a normal disconnect, not a request error: the status
	// line went out long ago, so there is nothing left to report to the client.
	for {
		select {
		case alarm, ok := <-live:
			if !ok {
				return nil // dropped for being a slow consumer
			}

			if err := writeSSE(response, alarm); err != nil {
				return nil
			}

			response.Flush()
		case <-keepalive.C:
			if _, err := io.WriteString(response, ": keepalive\n\n"); err != nil {
				return nil
			}

			response.Flush()
		case <-c.Request().Context().Done():
			return nil
		}
	}
}

// resumeFrom is the alarm id to resume after. EventSource sends Last-Event-ID
// automatically on reconnect; ?since_id= is the explicit override and wins.
func resumeFrom(params restgen.StreamAlarmsParams) uint64 {
	var sinceID uint64

	if params.LastEventID != nil && *params.LastEventID > 0 {
		sinceID = uint64(*params.LastEventID)
	}

	if params.SinceId != nil && *params.SinceId > 0 {
		sinceID = uint64(*params.SinceId)
	}

	return sinceID
}

func writeSSE(w io.Writer, alarm engine.Alarm) error {
	data, err := json.Marshal(toRESTAlarm(alarm))
	if err != nil {
		return err
	}

	_, err = fmt.Fprintf(w, "id: %d\ndata: %s\n\n", alarm.ID, data)

	return err
}

// parseSince: empty/"0" -> all; numeric -> epoch seconds; else RFC3339. An
// unparseable value is treated leniently as "all" rather than a 400, since the
// spec does not define an error case for this read endpoint.
func parseSince(raw string) time.Time {
	if raw == "" {
		return time.Time{}
	}

	if seconds, err := strconv.ParseFloat(raw, 64); err == nil {
		if seconds == 0 {
			return time.Time{}
		}

		return time.Unix(0, int64(seconds*nanosPerSecond))
	}

	if ts, err := time.Parse(time.RFC3339, raw); err == nil {
		return ts
	}

	return time.Time{}
}

// toRESTAlarm maps the engine's alarm onto the generated wire type. TS stays a
// string end to end, so the device's original timestamp is echoed verbatim.
func toRESTAlarm(alarm engine.Alarm) restgen.Alarm {
	return restgen.Alarm{
		Id:         int64(alarm.ID),
		EventId:    alarm.EventID,
		DeviceId:   alarm.DeviceID,
		RoomId:     alarm.RoomID,
		Ts:         alarm.TS,
		Confidence: alarm.Confidence,
		IngestedAt: alarm.IngestedAt,
	}
}
