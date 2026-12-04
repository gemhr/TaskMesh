package scheduler

import (
	"context"
	"log/slog"
	"runtime"
	"time"
)

// 租约到期只收紧可用条件，保留原占用、有效历史身份与释放责任。
func (s *Service) quarantineExpired(ctx context.Context, log *slog.Logger) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var polls int
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			polls++
			if polls%10 == 0 && log.Enabled(ctx, slog.LevelDebug) {
				var memory runtime.MemStats
				runtime.ReadMemStats(&memory)
				pool := s.db.Stats()
				log.Debug("resource_scheduler_runtime", "go_routines", runtime.NumGoroutine(), "heap_bytes", memory.HeapAlloc, "pool_wait_count", pool.WaitCount, "pool_wait_us", pool.WaitDuration.Microseconds())
			}
			work, cancel := context.WithTimeout(ctx, 650*time.Millisecond)
			_, err := s.db.ExecContext(work, `UPDATE environment_resources FORCE INDEX(resource_lease_due)
 SET state='QUARANTINED' WHERE state='OCCUPIED' AND lease_until<=UTC_TIMESTAMP(6)
 ORDER BY lease_until,id LIMIT 64`)
			cancel()
			if err != nil && ctx.Err() == nil {
				log.Warn("resource_quarantine_retry", "error", err)
			}
		}
	}
}
