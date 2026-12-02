package executor

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/gemhr/TaskMesh/internal/config"
	"github.com/gemhr/TaskMesh/internal/platform/control"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
)

func Run(ctx context.Context, _ config.Config, log *slog.Logger) error {
	path := os.Getenv("TASKMESH_JOURNAL_PATH")
	if path == "" {
		path = "data/journal.sqlite"
	}
	initCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	executorID := os.Getenv("TASKMESH_EXECUTOR_ID")
	if executorID == "" {
		executorID = "executor"
	}
	db, err := journal.OpenReceiver(initCtx, journal.Config{Path: path, ExecutorID: executorID})
	if err != nil {
		return err
	}
	defer db.Close()
	mode, synchronous, err := db.Settings(initCtx)
	if err != nil {
		return err
	}
	if mode != "wal" || synchronous != 2 {
		return fmt.Errorf("SQLite settings: journal_mode=%s synchronous=%d", mode, synchronous)
	}
	target := os.Getenv("TASKMESH_CONTROLLER_TARGET")
	if target == "" {
		target = "127.0.0.1:9090"
	}
	rpcCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	id, err := control.Identify(rpcCtx, target, true)
	stop()
	if err != nil {
		return fmt.Errorf("identify Controller: %w", err)
	}
	log.Info("service_started", "controller", id, "executor_id", executorID, "journal_volume_id", db.VolumeID(), "journal_mode", mode, "synchronous", synchronous)
	<-ctx.Done()
	log.Info("service_stopping")
	return nil
}
