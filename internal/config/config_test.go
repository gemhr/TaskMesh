package config

import (
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	for _, key := range []string{"TASKMESH_ENV", "TASKMESH_HTTP_ADDR", "TASKMESH_LOG_LEVEL", "TASKMESH_LOG_FORMAT", "TASKMESH_SHUTDOWN_TIMEOUT", "TASKMESH_HTTP_READ_HEADER_TIMEOUT"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}

	cfg, err := Load("taskmesh-api")
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		Service:           "taskmesh-api",
		Env:               "development",
		Addr:              "127.0.0.1:8080",
		LogLevel:          slog.LevelInfo,
		LogFormat:         "json",
		ShutdownTimeout:   5 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if cfg != want {
		t.Fatalf("Load() = %+v, want %+v", cfg, want)
	}
}

func TestLoadRejectsInvalidShutdownTimeout(t *testing.T) {
	t.Setenv("TASKMESH_LOG_LEVEL", "INFO")
	t.Setenv("TASKMESH_LOG_FORMAT", "json")
	t.Setenv("TASKMESH_SHUTDOWN_TIMEOUT", "0s")
	_, err := Load("taskmesh-controller")
	if err == nil || !strings.Contains(err.Error(), "TASKMESH_SHUTDOWN_TIMEOUT") {
		t.Fatalf("Load() error = %v", err)
	}
}
