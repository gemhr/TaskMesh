package generation

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/mysql"
)

func TestPipelineBackpressureAndResume(t *testing.T) {
	ctx, s := integration(t)
	job, _, _ := fixture(t, ctx, s, 11, 2)
	first, err := s.Claim(ctx, job, "completed", time.Minute)
	must(t, err)
	must(t, s.Generate(ctx, first))
	abandoned, err := s.Claim(ctx, job, "abandoned", time.Minute)
	must(t, err)

	cfg, err := mysql.FromEnv()
	must(t, err)
	cfg.MaxOpen, cfg.MaxIdle = 1, 1
	control, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer control.Close()
	s.db.SetMaxOpenConns(3) // 持锁连接及两个被阻塞的 Worker
	// 独占锁阻塞在线 Worker，让容量 1 的生产队列确定遇到背压。
	lock, err := s.db.BeginTx(ctx, nil)
	must(t, err)
	defer lock.Rollback()
	var id int64
	must(t, lock.QueryRowContext(ctx, "SELECT id FROM jobs WHERE id=? FOR UPDATE", job).Scan(&id))
	cancelled, cancel := context.WithCancel(ctx)
	defer cancel()
	type outcome struct {
		stats PipelineStats
		err   error
	}
	result := make(chan outcome, 1)
	go func() {
		stats, err := s.GenerateJob(cancelled, control, job, PipelineOptions{Workers: 2, QueueCapacity: 1, Lease: time.Second})
		result <- outcome{stats, err}
	}()
	// 元数据查询是快照读，真正 Worker 会在 Job 共享锁上等待。
	waitForRowLock(t, ctx, control)
	for s.db.Stats().InUse < 3 {
		must(t, waitRetry(ctx, 10*time.Millisecond))
	}
	waitBefore := control.Stats().WaitCount
	var pending int
	must(t, control.QueryRowContext(ctx, "SELECT COUNT(*) FROM job_batches WHERE job_id=? AND status='DONE'", job).Scan(&pending))
	if pending != 1 || control.Stats().WaitCount != waitBefore {
		t.Fatalf("控制池未能在生成池耗尽时读进度: %d", pending)
	}
	cancel()
	select {
	case got := <-result:
		if !errors.Is(got.err, context.Canceled) || got.stats.Backpressure == 0 || got.stats.PeakQueue != 1 {
			t.Fatalf("取消或背压: %+v %v", got.stats, got.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("取消后生成入口未退出")
	}
	must(t, lock.Rollback())
	assertRows(t, ctx, s, job, 2, 1)
	// 模拟失联后租约到期，续作不得采用旧认领。
	_, err = s.db.ExecContext(ctx, "UPDATE job_batches SET lease_until=UTC_TIMESTAMP(6) WHERE job_id=? AND batch_no=?", job, abandoned.BatchNo)
	must(t, err)
	if err = s.Generate(ctx, abandoned); !errors.Is(err, ErrClaim) {
		t.Fatalf("旧认领: %v", err)
	}
	stats, err := s.GenerateJob(ctx, nil, job, PipelineOptions{Workers: 2, QueueCapacity: 1, Lease: time.Second})
	must(t, err)
	if stats.PeakT3 < 2 || len(stats.T3Millis) != 5 {
		t.Fatalf("并发续作: %+v", stats)
	}
	assertRows(t, ctx, s, job, 11, 6)
	_, err = s.GenerateJob(ctx, nil, job, PipelineOptions{Workers: 2, QueueCapacity: 1, Lease: time.Second})
	must(t, err)
	assertRows(t, ctx, s, job, 11, 6)
}

func TestPipelineFailureDoesNotUndoCompletedBatch(t *testing.T) {
	ctx, s := integration(t)
	job, _, _ := fixture(t, ctx, s, 4, 2)
	claim, err := s.Claim(ctx, job, "first", time.Minute)
	must(t, err)
	must(t, s.Generate(ctx, claim))
	_, err = s.db.ExecContext(ctx, fmt.Sprintf("ALTER TABLE outbox_events ADD CONSTRAINT wp3_reject CHECK (JSON_EXTRACT(envelope,'$.plan_key') <> 3 OR JSON_EXTRACT(envelope,'$.manifest_id') <> %d)", job))
	must(t, err)
	t.Cleanup(func() { _, _ = s.db.Exec("ALTER TABLE outbox_events DROP CHECK wp3_reject") })
	opts := PipelineOptions{Workers: 2, QueueCapacity: 1, Lease: 200 * time.Millisecond}
	if _, err = s.GenerateJob(ctx, nil, job, opts); err == nil {
		t.Fatal("业务冲突应传播")
	}
	assertRows(t, ctx, s, job, 2, 1)
	_, err = s.db.ExecContext(ctx, "ALTER TABLE outbox_events DROP CHECK wp3_reject")
	must(t, err)
	_, err = s.GenerateJob(ctx, nil, job, opts)
	must(t, err)
	assertRows(t, ctx, s, job, 4, 2)
}

func TestSharedJobLockCompetesWithStop(t *testing.T) {
	ctx, s := integration(t)
	job, _, _ := fixture(t, ctx, s, 6, 2)
	a, err := s.Claim(ctx, job, "a", time.Minute)
	must(t, err)
	b, err := s.Claim(ctx, job, "b", time.Minute)
	must(t, err)
	c, err := s.Claim(ctx, job, "never-start", time.Minute)
	must(t, err)
	enter := make(chan struct{}, 2)
	release := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	results := [2]chan error{make(chan error, 1), make(chan error, 1)}
	for i, claim := range []Claim{a, b} {
		go func() {
			results[i] <- s.generate(ctx, claim, nil, &BatchMeasurement{enter: func() func() {
				enter <- struct{}{}
				select {
				case <-release[i]:
				case <-ctx.Done():
				}
				return func() {}
			}})
		}()
	}
	for range 2 {
		select {
		case <-enter:
		case <-ctx.Done():
			t.Fatal("两个 T3 未同时持有 Job 共享锁")
		}
	}
	started := time.Now()
	stop := make(chan error, 1)
	go func() {
		_, err := s.FailPermanently(ctx, job, "confirmed-t11", "required generation permanently failed", &c)
		stop <- err
	}()
	waitForRowLock(t, ctx, s.db)
	close(release[0])
	must(t, <-results[0])
	select {
	case err := <-stop:
		t.Fatalf("另一个共享锁未释放前停止操作提交: %v", err)
	default:
	}
	close(release[1])
	must(t, <-results[1])
	must(t, <-stop)
	var state, batch string
	must(t, s.db.QueryRowContext(ctx, `SELECT j.status,b.status FROM jobs j JOIN job_batches b ON b.job_id=j.id WHERE j.id=? AND b.batch_no=?`, job, c.BatchNo).Scan(&state, &batch))
	if state != "FAILING" || batch != "FAILED" {
		t.Fatal(state, batch)
	}
	t.Logf("两笔 T3 提交后 T11 提交，排他停止等待 %s，Job=%s Batch=%s", time.Since(started), state, batch)
	if _, err = s.Claim(ctx, job, "late", time.Minute); !errors.Is(err, ErrStopped) {
		t.Fatalf("迟到认领: %v", err)
	}
	if err = s.Generate(ctx, c); !errors.Is(err, ErrStopped) {
		t.Fatalf("迟到 T3: %v", err)
	}
	assertRows(t, ctx, s, job, 4, 2)
}

func waitForRowLock(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var name string
		var count int
		must(t, db.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE 'Innodb_row_lock_current_waits'").Scan(&name, &count))
		if count > 0 {
			return
		}
		must(t, waitRetry(ctx, 10*time.Millisecond))
	}
	t.Fatal("未观察到 MySQL 当前行锁等待")
}
