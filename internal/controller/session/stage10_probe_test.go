package session

import (
	"context"
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
)

func stage10Snapshot(t *testing.T, ctx context.Context, dir, phase string, db *sql.DB) map[string]int64 {
	t.Helper()
	if os.Getenv("TASKMESH_STAGE10_PROBE") != "1" {
		return nil
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	evidence(t, dir, "runtime-"+phase, map[string]any{
		"go_max_procs": runtime.GOMAXPROCS(0), "goroutines": runtime.NumGoroutine(),
		"heap_alloc": m.HeapAlloc, "total_alloc": m.TotalAlloc, "gc_cycles": m.NumGC,
		"gc_pause_ns": m.PauseTotalNs, "pool": db.Stats(),
	})
	container := strings.TrimSuffix(os.Getenv("TASKMESH_SESSION_BROKER"), "-rabbitmq-1") + "-mysql-1"
	const query = "SELECT DIGEST,COUNT_STAR,SUM_TIMER_WAIT,SUM_ROWS_EXAMINED,DIGEST_TEXT FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME='taskmesh' AND DIGEST IS NOT NULL"
	output, err := exec.CommandContext(ctx, "docker", "exec", container, "sh", "-ec",
		`MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -BN -e "$1"`, "query", query).Output()
	must(t, err)
	must(t, os.WriteFile(filepath.Join(dir, "digests-"+phase+".tsv"), output, 0600))
	return mysqlCounters(t, ctx, db)
}

func stage10Goroutines(t *testing.T, dir string) {
	t.Helper()
	file, err := os.Create(filepath.Join(dir, "goroutines-mid.pprof"))
	must(t, err)
	must(t, pprof.Lookup("goroutine").WriteTo(file, 0))
	must(t, file.Close())
}

func stage10Explain(t *testing.T, ctx context.Context, dir string, db *sql.DB, executorID string) {
	t.Helper()
	if os.Getenv("TASKMESH_STAGE10_PROBE") != "1" {
		return
	}
	var history, projection string
	must(t, db.QueryRowContext(ctx, `EXPLAIN ANALYZE SELECT id,execution_unit_id FROM execution_attempts
 WHERE executor_id=? ORDER BY id LIMIT 101`, executorID).Scan(&history))
	must(t, db.QueryRowContext(ctx, `EXPLAIN ANALYZE WITH targets AS (
 SELECT id,execution_unit_id,executor_id,executor_session_epoch FROM execution_attempts
 WHERE executor_id=? ORDER BY id LIMIT 100)`+controlIntentProjection, executorID).Scan(&projection))
	evidence(t, dir, "query-plans", map[string]string{"attempt_candidates": history, "stop_projection": projection})
}
