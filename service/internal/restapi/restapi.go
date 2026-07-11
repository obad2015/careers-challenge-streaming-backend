// Package restapi implements restgen.ServerInterface (generated from
// api/openapi.yaml) as a thin adapter over the engine, WAL and metrics.
//
// The handlers are split by concern:
//
//	ingest.go  POST /events
//	query.go   GET  /devices/{id}/health, /rooms/{id}/occupancy
//	alarms.go  GET  /alarms, /alarms/stream (SSE)
//
// Aggregation logic belongs in the engine; these files only translate between
// HTTP and it.
package restapi

import (
	"net/http"

	"github.com/labstack/echo/v4"

	restgen "github.com/obad2015/careers-challenge-streaming-backend/service/gen/rest"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/engine"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/metrics"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/wal"
)

// Server implements restgen.ServerInterface.
type Server struct {
	engine  *engine.Engine
	wal     *wal.WAL
	metrics *metrics.Metrics
}

// New returns a REST adapter over the running engine.
func New(eng *engine.Engine, eventLog *wal.WAL, met *metrics.Metrics) *Server {
	return &Server{engine: eng, wal: eventLog, metrics: met}
}

// GetMetrics serves the Prometheus text exposition format, straight from
// client_golang's handler.
func (s *Server) GetMetrics(c echo.Context) error {
	return echo.WrapHandler(s.metrics.Handler())(c)
}

// GetHealthz is the liveness probe.
func (s *Server) GetHealthz(c echo.Context) error {
	return c.JSON(http.StatusOK, restgen.Healthz{Status: "ok"})
}

// badRequest keeps the error shape identical across handlers.
func badRequest(c echo.Context, message string) error {
	return c.JSON(http.StatusBadRequest, restgen.Error{Error: message})
}
