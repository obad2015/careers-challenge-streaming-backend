package main

import (
	"context"
	"fmt"
	"time"

	"github.com/sethvargo/go-envconfig"
)

// Config holds every deployment-tunable knob, resolved from the environment
// at startup. Internal tuning constants that do not vary per deployment
// (shard count, queue capacities, WAL flush interval, SSE buffer size) stay
// as constants in their own packages rather than leaking into this surface.
type Config struct {
	// Port is the HTTP listen port for both ingest and the read endpoints.
	Port string `env:"PORT,default=8080"`
	// DataDir holds the WAL segment directory and alarms.jsonl. It is created
	// at startup if missing.
	DataDir string `env:"DATA_DIR,default=./data"`
	// ShutdownTimeout bounds the graceful drain of in-flight HTTP requests on
	// SIGTERM. Durability does not depend on it: a hard kill is covered by the
	// WAL, so this only avoids cutting off in-flight reads.
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT,default=5s"`
	// ReadHeaderTimeout caps how long a client may take to send its headers
	// (Slowloris guard). It bounds headers only -- the SSE feed and a blocked
	// ingest under backpressure both need an unbounded response/handler time.
	ReadHeaderTimeout time.Duration `env:"READ_HEADER_TIMEOUT,default=10s"`

	// WALRotateInterval is how long a single WAL segment stays open for writes
	// before a new one is started. Smaller segments prune at a finer grain;
	// larger ones mean fewer files to walk on replay.
	WALRotateInterval time.Duration `env:"WAL_ROTATE_INTERVAL,default=5m"`
	// WALRetention is how long a rotated segment is kept before being pruned.
	// It bounds both disk usage and recovery time, and must stay above
	// maxQueryWindow -- see Validate.
	WALRetention time.Duration `env:"WAL_RETENTION,default=75m"`
}

const (
	// maxQueryWindow is the widest window any read endpoint can ask for
	// (GET /rooms/{id}/occupancy?window=1h). It is not itself configurable --
	// it is fixed by the API contract -- but WAL retention is validated
	// against it, so it lives next to that check.
	maxQueryWindow = time.Hour

	// dataDirPerm is the mode for DATA_DIR: the service is the only writer,
	// but the WAL and alarm log stay world-readable for offline inspection.
	dataDirPerm = 0o755
)

// LoadConfig resolves Config from the process environment and validates it.
func LoadConfig(ctx context.Context) (*Config, error) {
	return loadConfigFrom(ctx, envconfig.OsLookuper())
}

// loadConfigFrom is the testable seam: tests pass envconfig.MapLookuper so
// they never have to mutate the real process environment.
func loadConfigFrom(ctx context.Context, l envconfig.Lookuper) (*Config, error) {
	var cfg Config
	if err := envconfig.ProcessWith(ctx, &envconfig.Config{
		Target:   &cfg,
		Lookuper: l,
	}); err != nil {
		return nil, fmt.Errorf("parse config from environment: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &cfg, nil
}

// Validate rejects configurations that would silently produce wrong answers
// rather than failing loudly.
func (c *Config) Validate() error {
	if c.Port == "" {
		return fmt.Errorf("PORT must not be empty")
	}

	if c.DataDir == "" {
		return fmt.Errorf("DATA_DIR must not be empty")
	}

	if c.ShutdownTimeout <= 0 {
		return fmt.Errorf("SHUTDOWN_TIMEOUT must be positive, got %s", c.ShutdownTimeout)
	}

	if c.ReadHeaderTimeout <= 0 {
		return fmt.Errorf("READ_HEADER_TIMEOUT must be positive, got %s", c.ReadHeaderTimeout)
	}

	if c.WALRotateInterval <= 0 {
		return fmt.Errorf("WAL_ROTATE_INTERVAL must be positive, got %s", c.WALRotateInterval)
	}

	if c.WALRetention <= 0 {
		return fmt.Errorf("WAL_RETENTION must be positive, got %s", c.WALRetention)
	}

	// The occupancy endpoint answers over a 1h window from state rebuilt by
	// replaying retained segments. Retention below that window means a restart
	// silently returns a truncated 1h occupancy history -- a wrong answer, not
	// a degraded one -- so refuse to start instead. The extra rotate interval
	// covers the active segment, which is only pruned once rotated out.
	if minRetention := maxQueryWindow + c.WALRotateInterval; c.WALRetention < minRetention {
		return fmt.Errorf(
			"WAL_RETENTION (%s) must be at least WAL_ROTATE_INTERVAL + the 1h max query window (%s), "+
				"otherwise a restart cannot rebuild the 1h occupancy window",
			c.WALRetention, minRetention,
		)
	}

	return nil
}
