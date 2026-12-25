package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gemhr/TaskMesh/internal/mcpserver"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
)

func main() {
	if err := run(); err != nil {
		slog.Error("mcp_stopped", "error", err)
		os.Exit(1)
	}
}
func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, closeMetrics := observability.Configure(ctx, slog.Default())
	defer closeMetrics()
	cfg := mcpserver.Config{Deployment: os.Getenv("TASKMESH_CI_DEPLOYMENT"), ClientToken: os.Getenv("TASKMESH_MCP_CLIENT_TOKEN"), API: os.Getenv("TASKMESH_MCP_API"), Host: os.Getenv("TASKMESH_MCP_HOST"), Origin: os.Getenv("TASKMESH_MCP_ORIGIN"), ReadToken: os.Getenv("TASKMESH_JOB_READ_TOKEN"), SubmitToken: os.Getenv("TASKMESH_SHARED_SUBMIT_TOKEN"), StopToken: os.Getenv("TASKMESH_JOB_STOP_TOKEN")}
	file, err := os.Open(os.Getenv("TASKMESH_MCP_GRANTS_FILE"))
	if err != nil {
		return errors.New("cannot open MCP grant configuration")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.Size() > 256<<10 {
		return errors.New("invalid MCP grant configuration size")
	}
	dec := json.NewDecoder(file)
	dec.DisallowUnknownFields()
	if dec.Decode(&cfg.Grants) != nil {
		return errors.New("invalid MCP grant configuration")
	}
	handler, err := mcpserver.New(cfg, observability.From(ctx))
	if err != nil {
		return err
	}
	addr := os.Getenv("TASKMESH_MCP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8090"
	}
	server := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 12 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err = <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
}
