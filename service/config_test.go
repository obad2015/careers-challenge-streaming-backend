package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/sethvargo/go-envconfig"
)

func TestLoadConfig(t *testing.T) {
	tests := []struct {
		name                  string
		env                   map[string]string
		wantPort              string
		wantDataDir           string
		wantShutdownTimeout   time.Duration
		wantWALRotateInterval time.Duration
		wantWALRetention      time.Duration
	}{
		{
			name:                  "defaults with empty env",
			env:                   nil,
			wantPort:              "8080",
			wantDataDir:           "./data",
			wantShutdownTimeout:   5 * time.Second,
			wantWALRotateInterval: 5 * time.Minute,
			wantWALRetention:      75 * time.Minute,
		},
		{
			name: "overrides from env",
			env: map[string]string{
				"PORT":                "9090",
				"DATA_DIR":            "/var/lib/teton",
				"SHUTDOWN_TIMEOUT":    "20s",
				"WAL_ROTATE_INTERVAL": "1m",
				"WAL_RETENTION":       "2h",
			},
			wantPort:              "9090",
			wantDataDir:           "/var/lib/teton",
			wantShutdownTimeout:   20 * time.Second,
			wantWALRotateInterval: time.Minute,
			wantWALRetention:      2 * time.Hour,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := loadConfigFrom(context.Background(), envconfig.MapLookuper(tc.env))
			if err != nil {
				t.Fatalf("loadConfigFrom: %v", err)
			}

			if cfg.Port != tc.wantPort {
				t.Errorf("Port = %q, want %q", cfg.Port, tc.wantPort)
			}

			if cfg.DataDir != tc.wantDataDir {
				t.Errorf("DataDir = %q, want %q", cfg.DataDir, tc.wantDataDir)
			}

			if cfg.ShutdownTimeout != tc.wantShutdownTimeout {
				t.Errorf("ShutdownTimeout = %s, want %s", cfg.ShutdownTimeout, tc.wantShutdownTimeout)
			}

			if cfg.WALRotateInterval != tc.wantWALRotateInterval {
				t.Errorf("WALRotateInterval = %s, want %s", cfg.WALRotateInterval, tc.wantWALRotateInterval)
			}

			if cfg.WALRetention != tc.wantWALRetention {
				t.Errorf("WALRetention = %s, want %s", cfg.WALRetention, tc.wantWALRetention)
			}
		})
	}
}

func TestLoadConfigInvalid(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{
			name:    "unparseable duration",
			env:     map[string]string{"WAL_RETENTION": "ninety minutes"},
			wantErr: "parse config from environment",
		},
		{
			name:    "empty data dir",
			env:     map[string]string{"DATA_DIR": ""},
			wantErr: "DATA_DIR must not be empty",
		},
		{
			name:    "non-positive rotate interval",
			env:     map[string]string{"WAL_ROTATE_INTERVAL": "0s"},
			wantErr: "WAL_ROTATE_INTERVAL must be positive",
		},
		{
			name:    "negative shutdown timeout",
			env:     map[string]string{"SHUTDOWN_TIMEOUT": "-1s"},
			wantErr: "SHUTDOWN_TIMEOUT must be positive",
		},
		{
			// Retention below the 1h query window would let a restart answer
			// occupancy?window=1h from a truncated history: a wrong answer, so
			// startup must fail rather than degrade silently.
			name:    "retention below max query window",
			env:     map[string]string{"WAL_RETENTION": "30m"},
			wantErr: "must be at least WAL_ROTATE_INTERVAL + the 1h max query window",
		},
		{
			// Exactly 1h is still short: the active segment is not pruned until
			// it rotates, so retention must cover the window plus one segment.
			name:    "retention equal to max query window",
			env:     map[string]string{"WAL_RETENTION": "1h"},
			wantErr: "must be at least WAL_ROTATE_INTERVAL + the 1h max query window",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadConfigFrom(context.Background(), envconfig.MapLookuper(tt.env))
			if err == nil {
				t.Fatalf("loadConfigFrom(%v) = nil error, want error containing %q", tt.env, tt.wantErr)
			}

			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %q, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

// The default retention must satisfy its own validation rule -- a regression
// here would mean the service refuses to start with no env set at all.
func TestDefaultRetentionCoversQueryWindow(t *testing.T) {
	cfg, err := loadConfigFrom(context.Background(), envconfig.MapLookuper(nil))
	if err != nil {
		t.Fatalf("loadConfigFrom: %v", err)
	}

	if got, wantMin := cfg.WALRetention, maxQueryWindow+cfg.WALRotateInterval; got < wantMin {
		t.Errorf("default WALRetention %s < required minimum %s", got, wantMin)
	}
}
