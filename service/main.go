// Command service ingests device events and serves real-time aggregations
// over them. It loads config, rebuilds state from disk, then starts the HTTP
// server generated from api/openapi.yaml.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"github.com/labstack/echo/v4"

	restgen "github.com/obad2015/careers-challenge-streaming-backend/service/gen/rest"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/engine"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/metrics"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/restapi"
	"github.com/obad2015/careers-challenge-streaming-backend/service/internal/wal"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	config, err := LoadConfig(context.Background())
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	slog.Info("starting",
		"port", config.Port,
		"data_dir", config.DataDir,
		"wal_rotate_interval", config.WALRotateInterval.String(),
		"wal_retention", config.WALRetention.String(),
	)

	if err := os.MkdirAll(config.DataDir, dataDirPerm); err != nil {
		slog.Error("failed to create data dir", "error", err)
		os.Exit(1)
	}

	serviceMetrics := metrics.New()
	eventEngine := engine.New(serviceMetrics)

	// Benchmark scaffolding. INGEST_MODE=queued restores the 64k queue and the 16
	// workers; PROFILE=1 turns on mutex and block profiling behind pprof on :6060.
	if os.Getenv("PROFILE") == "1" {
		runtime.SetMutexProfileFraction(1)
		runtime.SetBlockProfileRate(1)

		go func() {
			//nolint:gosec // scratch profiling endpoint, benchmark builds only
			if err := http.ListenAndServe("localhost:6060", nil); err != nil {
				slog.Error("pprof server", "error", err)
			}
		}()

		slog.Info("profiling enabled", "pprof", "localhost:6060")
	}

	if os.Getenv("INGEST_MODE") == "queued" {
		eventEngine.StartQueue()

		defer func() {
			slog.Info("queue high water",
				"peak_depth", eventEngine.QueueHighWater(),
				"capacity", eventEngine.QueueCap(),
				"pct_of_cap", float64(eventEngine.QueueHighWater())/float64(eventEngine.QueueCap())*100,
			)
			eventEngine.StopQueue()
		}()

		slog.Info("ingest mode", "mode", "queued",
			"queue_cap", eventEngine.QueueCap(), "workers", 16)
	} else {
		slog.Info("ingest mode", "mode", "inline")
	}

	eventLog, err := recoverState(config, eventEngine)
	if err != nil {
		slog.Error("recovery failed", "error", err)
		os.Exit(1)
	}

	serviceMetrics.RegisterWALSegmentCount(eventLog.SegmentCount)

	router := echo.New()
	router.HideBanner = true
	router.HidePort = true
	restgen.RegisterHandlers(router, restapi.New(eventEngine, eventLog, serviceMetrics))

	httpServer := &http.Server{
		Addr:              ":" + config.Port,
		Handler:           router,
		ReadHeaderTimeout: config.ReadHeaderTimeout,
	}

	serverErrCh := make(chan error, 1)

	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
		}
	}()

	slog.Info("listening", "addr", httpServer.Addr)

	signalCh := make(chan os.Signal, 1)
	signal.Notify(signalCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-signalCh:
		slog.Info("shutting down")
	case err := <-serverErrCh:
		// Without this, a failed listener (e.g. port in use) would block main
		// on <-signalCh forever with no way to signal failure.
		slog.Error("http server error", "error", err)
		os.Exit(1)
	}

	shutdown(config, httpServer, eventEngine, eventLog)
}

// recover rebuilds in-memory state from disk and opens the WAL for writing.
//
// Order matters: alarms.jsonl is the dedup source of truth, so it must be
// loaded before the WAL is replayed through the same event_id-checked apply
// path -- otherwise a fall already recorded as an alarm would be re-emitted as
// a new one. The WAL is opened for writing only after replay, since Open
// starts a fresh segment.
func recoverState(config *Config, eventEngine *engine.Engine) (*wal.WAL, error) {
	start := time.Now()

	alarmLogPath := filepath.Join(config.DataDir, "alarms.jsonl")
	alarmsLoaded := loadAlarmLog(eventEngine, alarmLogPath)

	if err := eventEngine.Alarms.OpenLog(alarmLogPath); err != nil {
		return nil, err
	}

	walDir := filepath.Join(config.DataDir, "wal")

	segments, events, err := wal.ReplayAll(walDir, func(line []byte) error {
		event, err := engine.DecodeStored(line)
		if err != nil {
			return err
		}

		eventEngine.Replay(event, time.Now())

		return nil
	})
	if err != nil {
		return nil, err
	}

	slog.Info("recovery complete",
		"segments_replayed", segments,
		"events_replayed", events,
		"alarms_loaded", alarmsLoaded,
		"duration", time.Since(start).String(),
	)

	return wal.Open(walDir, config.WALRotateInterval, config.WALRetention)
}

// shutdown is a courtesy, not the correctness mechanism: a hard kill relies on
// the WAL and alarm log, not on this path. Nothing needs draining, since ingest
// applies events on the handler goroutine.
func shutdown(config *Config, httpServer *http.Server, eventEngine *engine.Engine, eventLog *wal.WAL) {
	ctx, cancel := context.WithTimeout(context.Background(), config.ShutdownTimeout)
	defer cancel()

	// A timeout here just means in-flight reads were cut off; ingest durability
	// is the WAL's job. Worth a log line, not an exit code.
	if err := httpServer.Shutdown(ctx); err != nil {
		slog.Warn("graceful shutdown did not complete", "error", err)
	}

	eventLog.Close()

	if err := eventEngine.Alarms.Close(); err != nil {
		slog.Warn("failed to close alarm log", "error", err)
	}

	slog.Info("shutdown complete")
}

// loadAlarmLog restores alarm + dedup state from alarms.jsonl. A missing file
// is the normal first-boot case, not an error.
func loadAlarmLog(eventEngine *engine.Engine, path string) int {
	file, err := os.Open(path)
	if err != nil {
		if !os.IsNotExist(err) {
			slog.Error("failed to open alarm log for reading", "error", err)
		}

		return 0
	}
	defer file.Close()

	loaded, err := eventEngine.Alarms.LoadLog(file)
	if err != nil {
		slog.Error("failed to load alarm log", "error", err)
	}

	return loaded
}
