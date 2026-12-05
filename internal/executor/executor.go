package executor

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/gemhr/TaskMesh/internal/config"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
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
	m := observability.From(ctx)
	m.Event("execution_cancel", "budget_exhausted", 0)
	m.Set("runners", 0)
	m.Set("executor_slots_used", 0)
	defer m.Sample(ctx, "journal", journal.MonitoringKeys(), 15*time.Second, 150*time.Millisecond, db.MonitoringSnapshot)()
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
	execution, err := loadExecutionConfig()
	if err != nil {
		return err
	}
	return runRegistered(ctx, target, executorID, db, log, mode, synchronous, execution)
}
