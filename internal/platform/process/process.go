package process

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/gemhr/TaskMesh/internal/config"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
)

func Main(service string, run func(context.Context, config.Config, *slog.Logger) error) {
	cfg, err := config.Load(service)
	if err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("configuration_failed", "service", service, "error", err)
		os.Exit(1)
	}
	options := &slog.HandlerOptions{Level: cfg.LogLevel}
	var handler slog.Handler = slog.NewJSONHandler(os.Stdout, options)
	if cfg.LogFormat == "text" {
		handler = slog.NewTextHandler(os.Stdout, options)
	}
	log := slog.New(handler).With("service", cfg.Service, "environment", cfg.Env)
	slog.SetDefault(log)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, closeMetrics := observability.Configure(ctx, log)
	err = run(ctx, cfg, log)
	closeMetrics()
	stop()
	if err != nil {
		log.Error("service_failed", "error", err)
		os.Exit(1)
	}
	log.Info("service_stopped")
}
