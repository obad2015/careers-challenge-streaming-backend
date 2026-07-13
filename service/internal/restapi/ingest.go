package restapi

import (
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/labstack/echo/v4"

	restgen "github.com/obad2015/careers-challenge-streaming-backend/service/gen/rest"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/engine"
)

// maxBodyBytes bounds a single /events POST body; real events are a few hundred
// bytes, this just guards against abuse.
const maxBodyBytes = 16 * 1024

// IngestEvent validates the event, appends it to the WAL, then hands it to the
// engine. This handler must stay fast: the generator sends synchronously, so
// handler latency directly throttles the sender's rate.
//
// The body is read raw rather than bound to restgen.Event, because the WAL
// stores the exact bytes that were accepted -- replay then reconstructs
// precisely what was ingested.
func (s *Server) IngestEvent(c echo.Context) error {
	receivedAt := time.Now()

	body, err := io.ReadAll(io.LimitReader(c.Request().Body, maxBodyBytes+1))
	if err != nil {
		return badRequest(c, "failed to read body")
	}

	if len(body) > maxBodyBytes {
		s.metrics.IncRejected(string(engine.ReasonMalformedJSON))

		return badRequest(c, "body too large")
	}

	event, reason, err := engine.ParseEvent(body, receivedAt)
	if err != nil {
		s.metrics.IncRejected(string(reason))

		return badRequest(c, err.Error())
	}

	event.ReceivedAt = receivedAt

	// WAL before apply, so recovery never replays less than we aggregated. The
	// append is buffered and fsynced on the commit tick, so a hard kill can still
	// lose up to that window of already-202'd events.
	if err := s.wal.Append(body); err != nil {
		slog.Error("wal append failed", "error", err)

		return c.JSON(http.StatusInternalServerError, restgen.Error{Error: "internal error"})
	}

	// Applied inline, so a fall is on the SSE feed before the 202 goes out.
	// Overload blocks this handler on the WAL and entity locks: delay, never drop.
	if s.engine.Queued() {
		s.engine.Enqueue(event)
	} else {
		s.engine.Apply(event, receivedAt)
	}

	s.metrics.IncIngested(string(event.Type))

	return c.JSON(http.StatusAccepted, restgen.IngestAccepted{Ok: true})
}
