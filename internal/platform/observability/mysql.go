package observability

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/mysql"
)

// 每实例只使用一个观测连接。采样仅读现有索引，150 ms 超时覆盖全轮。
func ObserveMySQL(ctx context.Context, cfg mysql.Config, log *slog.Logger) func() {
	m := From(ctx)
	if m == nil || os.Getenv("TASKMESH_METRICS_DB_SAMPLE") != "1" {
		return func() {}
	}
	if user := os.Getenv("TASKMESH_METRICS_DB_USER"); user != "" {
		cfg.User, cfg.Password = user, os.Getenv("TASKMESH_METRICS_DB_PASSWORD")
	}
	cfg.MaxOpen, cfg.MaxIdle = 1, 1
	db, err := mysql.Pool(cfg)
	if err != nil {
		log.Warn("metrics_pool_failed", "error", err)
		return func() {}
	}
	pool := m.TrackPool("observation", db)
	stop := m.Sample(ctx, "mysql", []string{"outbox_unsettled", "outbox_due_age_seconds", "outbox_without_timestamp", "scheduler_waiting",
		"resource_available", "resource_occupied", "resource_releasing", "resource_quarantined", "resource_quarantined_overdue_seconds"}, 15*time.Second, 150*time.Millisecond, func(call context.Context) ([]float64, error) {
		return observeMySQL(call, db)
	})
	return func() { stop(); pool(); _ = db.Close() }
}

func observeMySQL(ctx context.Context, db *sql.DB) ([]float64, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	result := make([]float64, 9)
	// 上限 200001 表示至少 200001。重试和认领可改变 available_at，初始哨兵单独计数。
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(available_at='1970-01-01 00:00:00'),0)
 FROM (SELECT available_at FROM outbox_events FORCE INDEX(outbox_due) WHERE available_at IS NOT NULL ORDER BY available_at LIMIT 200001) s`).Scan(&result[0], &result[2])
	if err != nil {
		return nil, err
	}
	err = tx.QueryRowContext(ctx, `SELECT COALESCE(GREATEST(0,TIMESTAMPDIFF(SECOND,(SELECT available_at
 FROM outbox_events FORCE INDEX(outbox_due) WHERE available_at>'1970-01-01 00:00:00' ORDER BY available_at LIMIT 1),UTC_TIMESTAMP(6))),0)`).Scan(&result[1])
	if err != nil {
		return nil, err
	}
	for _, state := range []string{"PLANNED", "HANDOFF"} {
		var count float64
		err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM (SELECT id FROM environment_runs FORCE INDEX(environment_due) WHERE status=? LIMIT 20001) s`, state).Scan(&count)
		if err != nil {
			return nil, err
		}
		result[3] += count
	}
	for i, state := range []string{"AVAILABLE", "OCCUPIED", "RELEASING", "QUARANTINED"} {
		err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM (SELECT id FROM environment_resources FORCE INDEX(resource_lease_due) WHERE state=? LIMIT 20001) s`, state).Scan(&result[4+i])
		if err != nil {
			return nil, err
		}
	}
	err = tx.QueryRowContext(ctx, `SELECT COALESCE(GREATEST(0,TIMESTAMPDIFF(SECOND,(SELECT lease_until
 FROM environment_resources FORCE INDEX(resource_lease_due) WHERE state='QUARANTINED' ORDER BY lease_until LIMIT 1),UTC_TIMESTAMP(6))),0)`).Scan(&result[8])
	if err != nil {
		return nil, err
	}
	return result, tx.Commit()
}
