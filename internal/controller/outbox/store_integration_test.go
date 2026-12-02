package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"github.com/gemhr/TaskMesh/internal/platform/mysql/mysqlquery"
	driver "github.com/go-sql-driver/mysql"
)

func requireOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func openFixture(t *testing.T) (context.Context, *sql.DB, mysql.Config) {
	t.Helper()
	if os.Getenv("TASKMESH_OUTBOX_INTEGRATION") != "1" {
		t.Skip("需要 WP1 隔离 MySQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	cfg, err := mysql.FromEnv()
	requireOK(t, err)
	cfg.InterpolateParams = true
	db, err := mysql.Open(ctx, cfg)
	requireOK(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return ctx, db, cfg
}

func generateFixture(t *testing.T, ctx context.Context, db *sql.DB, key string, count int) (int64, map[string]generation.Envelope) {
	t.Helper()
	return generateFixtureAtEpoch(t, ctx, db, key, count, 1)
}

func generateFixtureAtEpoch(t *testing.T, ctx context.Context, db *sql.DB, key string, count int, epoch int64) (int64, map[string]generation.Envelope) {
	t.Helper()
	plan := generation.Plan{ExecutorID: "outbox-" + key, Items: make([]string, count)}
	for i := range plan.Items {
		plan.Items[i] = fmt.Sprintf("outbox:v1:%09d", i)
	}
	_, err := db.ExecContext(ctx, `INSERT INTO executor_nodes VALUES (?,?,TIMESTAMPADD(HOUR,1,UTC_TIMESTAMP(6)),'INDEPENDENT')`, plan.ExecutorID, epoch)
	requireOK(t, err)
	s := generation.New(db)
	job, err := s.Accept(ctx, "wp1-outbox", key, plan)
	requireOK(t, err)
	requireOK(t, s.Initialize(ctx, job, plan, min(count, 500)))
	_, err = s.GenerateJob(ctx, nil, job, generation.PipelineOptions{Workers: 2, QueueCapacity: 2, Lease: time.Minute})
	requireOK(t, err)
	rows, err := db.QueryContext(ctx, `SELECT o.message_id,o.envelope FROM outbox_events o
 JOIN execution_attempts a ON a.id=o.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id
 WHERE u.job_id=?`, job)
	requireOK(t, err)
	defer rows.Close()
	expected := make(map[string]generation.Envelope, count)
	for rows.Next() {
		var id string
		var body []byte
		requireOK(t, rows.Scan(&id, &body))
		var e generation.Envelope
		requireOK(t, json.Unmarshal(body, &e))
		if id != fmt.Sprintf("execute-%d", e.AttemptID) || id != e.MessageID || e.ManifestID != job || e.ExecutorID != plan.ExecutorID || e.Epoch != epoch || e.Kind != "EXECUTE" {
			t.Fatalf("正式命令错误 %+v", e)
		}
		expected[id] = e
	}
	requireOK(t, rows.Err())
	if len(expected) != count {
		t.Fatalf("正式生成 %d，预期 %d", len(expected), count)
	}
	return job, expected
}

func claimOne(t *testing.T, ctx context.Context, s *Store, owner string, lease time.Duration) Claim {
	t.Helper()
	claims, _, err := s.ClaimBatch(ctx, owner, 1, lease)
	requireOK(t, err)
	if len(claims) != 1 {
		t.Fatalf("预期单条认领，实际 %d", len(claims))
	}
	return claims[0]
}

func assertSettlement(t *testing.T, ctx context.Context, s *Store, claim Claim, disposition Disposition, delay time.Duration, want UpdateResult) {
	t.Helper()
	got, err := s.Settle(ctx, claim.Ownership, disposition, delay)
	requireOK(t, err)
	if got != want {
		t.Fatalf("回写 %s，预期 %s", got, want)
	}
}

func assertEmpty(t *testing.T, ctx context.Context, s *Store) {
	t.Helper()
	got, stats, err := s.ClaimBatch(ctx, "empty", MaxBatch, time.Minute)
	requireOK(t, err)
	if len(got) != 0 || stats.Transactions != 0 || stats.SQL != 1 {
		t.Fatalf("空闲扫描认领 %d 条，统计 %+v", len(got), stats)
	}
}

func TestOutboxLeaseAndLifecycle(t *testing.T) {
	ctx, db, _ := openFixture(t)
	s := New(db)
	assertEmpty(t, ctx, s)
	for _, n := range []int{0, MaxBatch + 1} {
		if _, _, err := s.ClaimBatch(ctx, "bad", n, time.Minute); err == nil {
			t.Fatal("接受无效批量大小")
		}
	}
	job, expected := generateFixture(t, ctx, db, "lease", 1)
	a := claimOne(t, ctx, s, "owner-a", time.Minute)
	if _, ok := expected[a.MessageID]; !ok {
		t.Fatal(a)
	}
	var generation int64
	var lease string
	requireOK(t, db.QueryRowContext(ctx, "SELECT claim_generation, CAST(lease_until AS CHAR) FROM outbox_events WHERE message_id=? AND status='CLAIMED' AND owner=?", a.MessageID, a.Owner).Scan(&generation, &lease))
	persisted, err := time.Parse("2006-01-02 15:04:05", lease)
	requireOK(t, err)
	if generation != 1 || !persisted.Equal(a.LeaseUntil) {
		t.Fatal(a, lease)
	}
	assertEmpty(t, ctx, s)
	// 模拟数据库时钟恰好到达截止点，无需等待主机时钟。
	_, err = db.ExecContext(ctx, "UPDATE outbox_events SET lease_until=UTC_TIMESTAMP(6) WHERE message_id=?", a.MessageID)
	requireOK(t, err)
	assertSettlement(t, ctx, s, a, Published, 0, OwnershipLost)
	b := claimOne(t, ctx, s, "owner-b", time.Minute)
	if b.Generation != 2 || b.MessageID != a.MessageID || b.AttemptID != a.AttemptID || string(b.Envelope) != string(a.Envelope) {
		t.Fatal(b)
	}
	assertSettlement(t, ctx, s, a, Published, 0, OwnershipLost)
	_, err = db.ExecContext(ctx, "UPDATE outbox_events SET lease_until=UTC_TIMESTAMP(6) WHERE message_id=?", a.MessageID)
	requireOK(t, err)
	c := claimOne(t, ctx, s, "owner-b", time.Minute)
	if c.Generation != 3 {
		t.Fatal(c)
	}
	assertSettlement(t, ctx, s, b, Published, 0, OwnershipLost)
	assertSettlement(t, ctx, s, c, Retry, time.Minute, Updated)
	assertEmpty(t, ctx, s)
	_, err = db.ExecContext(ctx, "UPDATE outbox_events SET next_attempt_at=UTC_TIMESTAMP(6) WHERE message_id=?", c.MessageID)
	requireOK(t, err)
	d := claimOne(t, ctx, s, "owner-c", time.Minute)
	assertSettlement(t, ctx, s, d, Published, 0, Updated)
	assertSettlement(t, ctx, s, d, Published, 0, StateConflict)
	assertEmpty(t, ctx, s)
	t.Logf("Job %d 同一稳定消息 %s，认领代次 1→2→3→4", job, d.MessageID)

	job, _ = generateFixture(t, ctx, db, "stop", 3)
	claimed := claimOne(t, ctx, s, "pre-stop", time.Minute)
	_, err = db.ExecContext(ctx, "UPDATE jobs SET status='CANCELLING',stop_reason='fixture' WHERE id=?", job)
	requireOK(t, err)
	assertSettlement(t, ctx, s, claimed, Published, 0, StateConflict)
	assertEmpty(t, ctx, s)
}

func TestOutboxEligibilityAndRollback(t *testing.T) {
	ctx, db, cfg := openFixture(t)
	s := New(db)
	_, expected := generateFixture(t, ctx, db, "eligibility", 1)
	var id string
	var attempt, unit int64
	for key, e := range expected {
		id, attempt, unit = key, e.AttemptID, e.UnitID
	}
	for _, change := range []struct {
		set, restore string
		arg          any
	}{
		{"UPDATE execution_units SET current_attempt_id=NULL WHERE id=?", "UPDATE execution_units u JOIN execution_attempts a ON a.execution_unit_id=u.id SET u.current_attempt_id=a.id WHERE u.id=?", unit},
		{"UPDATE execution_attempts SET status='REVOKED' WHERE id=?", "UPDATE execution_attempts SET status='ASSIGNED' WHERE id=?", attempt},
		{"UPDATE executor_nodes SET session_epoch=2 WHERE id=?", "UPDATE executor_nodes SET session_epoch=1 WHERE id=?", "outbox-eligibility"},
		{"UPDATE executor_nodes SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", "UPDATE executor_nodes SET lease_until=TIMESTAMPADD(HOUR,1,UTC_TIMESTAMP(6)) WHERE id=?", "outbox-eligibility"},
		{"UPDATE outbox_events SET status='VOID' WHERE message_id=?", "UPDATE outbox_events SET status='PENDING' WHERE message_id=?", id},
	} {
		_, err := db.ExecContext(ctx, change.set, change.arg)
		requireOK(t, err)
		assertEmpty(t, ctx, s)
		_, err = db.ExecContext(ctx, change.restore, change.arg)
		requireOK(t, err)
	}
	tx, err := db.BeginTx(ctx, nil)
	requireOK(t, err)
	defer tx.Rollback()
	n, err := mysqlquery.New(tx).MarkOutboxClaimed(ctx, mysqlquery.MarkOutboxClaimedParams{Owner: sql.NullString{String: "rolled-back", Valid: true}, LeaseDeadline: sql.NullTime{Time: time.Now().UTC().Add(time.Minute), Valid: true}, Ids: []string{id}})
	requireOK(t, err)
	if n != 1 {
		t.Fatal(n)
	}
	requireOK(t, tx.Rollback())
	claim := claimOne(t, ctx, s, "after-rollback", time.Minute)
	if claim.Generation != 1 {
		t.Fatal(claim)
	}
	assertSettlement(t, ctx, s, claim, Published, 0, Updated)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if c, _, err := s.ClaimBatch(cancelled, "cancel", 1, time.Minute); len(c) != 0 || !errors.Is(err, context.Canceled) {
		t.Fatal(c, err)
	}
	detached, err := mysql.Open(ctx, cfg)
	requireOK(t, err)
	requireOK(t, detached.Close())
	if c, _, err := New(detached).ClaimBatch(ctx, "closed", 1, time.Minute); len(c) != 0 || err == nil {
		t.Fatal(c, err)
	}
}

func TestOutboxLockCompetition(t *testing.T) {
	ctx, db, cfg := openFixture(t)
	job, _ := generateFixture(t, ctx, db, "lock", 1)
	cfg.MaxOpen, cfg.MaxIdle = 1, 1
	separate, err := mysql.Open(ctx, cfg)
	requireOK(t, err)
	defer separate.Close()
	_, err = separate.ExecContext(ctx, "SET SESSION innodb_lock_wait_timeout=1")
	requireOK(t, err)
	tx, err := db.BeginTx(ctx, nil)
	requireOK(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "UPDATE jobs SET status='CANCELLING',stop_reason='fixture' WHERE id=?", job)
	requireOK(t, err)
	done := make(chan ClaimStats, 1)
	fail := make(chan error, 1)
	go func() {
		got, stats, e := New(separate).ClaimBatch(ctx, "blocked", 1, time.Minute)
		if e != nil || len(got) != 0 {
			fail <- fmt.Errorf("停止事务后认领 %+v %v", got, e)
			return
		}
		done <- stats
	}()
	// 持有 Job 排他锁跨过真实 1s InnoDB 超时，再提交停止。
	select {
	case <-time.After(1300 * time.Millisecond):
	case e := <-fail:
		t.Fatal(e)
	case stats := <-done:
		t.Fatalf("过早完成 %+v", stats)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	requireOK(t, tx.Commit())
	select {
	case stats := <-done:
		if stats.Retries < 1 {
			t.Fatalf("未发生锁等待重试 %+v", stats)
		}
		t.Logf("真实 Job 行锁等待被重试，停止后复查拒绝 %+v", stats)
	case e := <-fail:
		t.Fatal(e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	assertEmpty(t, ctx, New(db))
}

func TestOutboxDatabaseFailure(t *testing.T) {
	ctx, db, cfg := openFixture(t)
	job, _ := generateFixture(t, ctx, db, "connection-loss", 1)
	cfg.MaxOpen, cfg.MaxIdle = 1, 1
	separate, err := mysql.Open(ctx, cfg)
	requireOK(t, err)
	defer separate.Close()
	var victim int
	requireOK(t, separate.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&victim))
	blocker, err := db.BeginTx(ctx, nil)
	requireOK(t, err)
	defer blocker.Rollback()
	_, err = blocker.ExecContext(ctx, "SELECT id FROM jobs WHERE id=? FOR UPDATE", job)
	requireOK(t, err)
	done := make(chan error, 1)
	go func() {
		claims, _, err := New(separate).ClaimBatch(ctx, "connection-lost", 1, time.Minute)
		if len(claims) != 0 || err == nil {
			done <- fmt.Errorf("连接中断没有拒绝认领 %d %v", len(claims), err)
			return
		}
		done <- nil
	}()
	// 在服务器观察到该连接执行锁定读以后，真正关闭该会话。
	for {
		var waiting int
		requireOK(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID=? AND INFO LIKE '%FOR SHARE%'", victim).Scan(&waiting))
		if waiting == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	_, err = db.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", victim))
	requireOK(t, err)
	requireOK(t, <-done)
	requireOK(t, blocker.Rollback())
	claim := claimOne(t, ctx, New(separate), "after-loss", time.Minute)
	if claim.Generation != 1 {
		t.Fatal(claim)
	}
	assertSettlement(t, ctx, New(separate), claim, Published, 0, Updated)
	t.Log("真实 MySQL 会话中断，未暴露认领；重连后按首代认领")
}

func TestOutboxDeadlockRetryLimit(t *testing.T) {
	ctx, db, _ := openFixture(t)
	first, _ := generateFixture(t, ctx, db, "deadlock-first", 1)
	second, _ := generateFixture(t, ctx, db, "deadlock-second", 1)
	a, err := db.BeginTx(ctx, nil)
	requireOK(t, err)
	defer a.Rollback()
	b, err := db.BeginTx(ctx, nil)
	requireOK(t, err)
	defer b.Rollback()
	lock := func(tx *sql.Tx, id int64) error {
		var ignored int64
		return tx.QueryRowContext(ctx, "SELECT id FROM jobs WHERE id=? FOR UPDATE", id).Scan(&ignored)
	}
	requireOK(t, lock(a, first))
	requireOK(t, lock(b, second))
	done := make(chan error, 1)
	go func() { done <- lock(a, second) }()
	right := lock(b, first)
	left := <-done
	var deadlock *driver.MySQLError
	victim := left
	survivor := right
	if victim == nil {
		victim, survivor = right, left
	}
	if survivor != nil || !errors.As(victim, &deadlock) || deadlock.Number != 1213 ||
		!retry(ctx, 0, victim) || retry(ctx, 2, victim) || retry(ctx, 0, errors.Join(ErrCommitUnknown, victim)) {
		t.Fatalf("死锁分类/重试预算错误 %v %v", left, right)
	}
	t.Log("MySQL 返回真实 1213；安全重试有上限，提交未知错误拒绝自动重试")
}

func TestOutboxPerformance(t *testing.T) {
	ctx, db, cfg := openFixture(t)
	s := New(db)
	// Stage3 DDL 写入的 4 条正式命令，验证 006 升级保留正文及默认资格。
	upgraded, _, err := s.ClaimBatch(ctx, "upgrade-audit", 4, time.Minute)
	requireOK(t, err)
	if len(upgraded) != 4 {
		t.Fatalf("历史命令数 %d", len(upgraded))
	}
	for _, claim := range upgraded {
		var envelope generation.Envelope
		requireOK(t, json.Unmarshal(claim.Envelope, &envelope))
		if envelope.MessageID != claim.MessageID || envelope.AttemptID != claim.AttemptID || envelope.ExecutorID != "wp1-virtual" || claim.Generation != 1 {
			t.Fatal(claim)
		}
		assertSettlement(t, ctx, s, claim, Published, 0, Updated)
	}
	t.Log("Stage3 基线 4 条 EXECUTE 命令升级、首次认领和回写通过")
	var isolation, version string
	var redo, binlog, syncBin int
	requireOK(t, db.QueryRowContext(ctx, "SELECT VERSION(),@@transaction_isolation,@@innodb_flush_log_at_trx_commit,@@log_bin,@@sync_binlog").Scan(&version, &isolation, &redo, &binlog, &syncBin))
	if redo != 1 || binlog != 1 || syncBin != 1 || isolation != "REPEATABLE-READ" {
		t.Fatal(version, isolation, redo, binlog, syncBin)
	}
	t.Logf("MySQL %s %s redo=%d binlog=%d sync_binlog=%d", version, isolation, redo, binlog, syncBin)
	for _, round := range []struct {
		name                  string
		count, workers, batch int
	}{
		{"small", 1000, 1, 100}, {"serial", 10000, 1, 250}, {"parallel", 10000, 4, 250}, {"parallel-small", 10000, 4, 100},
	} {
		t.Run(round.name, func(t *testing.T) {
			generationStart := time.Now()
			_, expected := generateFixture(t, ctx, db, round.name, round.count)
			generationSeconds := time.Since(generationStart).Seconds()
			due, err := mysqlquery.New(db).ScanDueOutbox(ctx, int32(round.count+1))
			requireOK(t, err)
			if len(due) != len(expected) {
				t.Fatalf("合法候选 %d，预期 %d", len(due), len(expected))
			}
			for _, row := range due {
				if _, ok := expected[row.MessageID]; !ok {
					t.Fatal(row)
				}
			}
			cfg.MaxOpen, cfg.MaxIdle = round.workers, round.workers
			claimDB, err := mysql.Open(ctx, cfg)
			requireOK(t, err)
			defer claimDB.Close()
			connectionIDs := make([]int, round.workers)
			conns := make([]*sql.Conn, round.workers)
			for i := range conns {
				conns[i], err = claimDB.Conn(ctx)
				requireOK(t, err)
				requireOK(t, conns[i].QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connectionIDs[i]))
			}
			for _, conn := range conns {
				requireOK(t, conn.Close())
			}
			plan, actualPlan := explainScan(t, ctx, db, round.batch)
			var heldLocks []string
			if round.name == "small" {
				heldLocks = inspectClaimLocks(t, ctx, db, round.batch)
			}
			before := claimDB.Stats()
			metricsBefore := lockMetrics(t, ctx, db)
			type outcome struct {
				claims []Claim
				stats  ClaimStats
				err    error
			}
			results := make(chan outcome, round.workers)
			start := make(chan struct{})
			var workers sync.WaitGroup
			for i := range round.workers {
				workers.Go(func() {
					<-start
					s := New(claimDB)
					owner := fmt.Sprintf("worker-%d", i)
					var o outcome
					for {
						claims, stats, err := s.ClaimBatch(ctx, owner, round.batch, 10*time.Minute)
						o.stats.SQL += stats.SQL
						o.stats.Transactions += stats.Transactions
						o.stats.Commits += stats.Commits
						o.stats.Retries += stats.Retries
						o.stats.Candidates += stats.Candidates
						o.claims = append(o.claims, claims...)
						if err != nil || len(claims) == 0 {
							o.err = err
							results <- o
							return
						}
					}
				})
			}
			started := time.Now()
			close(start)
			workers.Wait()
			elapsed := time.Since(started)
			after := claimDB.Stats()
			metricsAfter := lockMetrics(t, ctx, db)
			close(results)
			seen := map[string]Claim{}
			var totals ClaimStats
			duplicates, extra := 0, 0
			for o := range results {
				requireOK(t, o.err)
				totals.SQL += o.stats.SQL
				totals.Transactions += o.stats.Transactions
				totals.Commits += o.stats.Commits
				totals.Retries += o.stats.Retries
				totals.Candidates += o.stats.Candidates
				for _, c := range o.claims {
					if _, ok := seen[c.MessageID]; ok {
						duplicates++
					}
					var envelope generation.Envelope
					requireOK(t, json.Unmarshal(c.Envelope, &envelope))
					if expected[c.MessageID] != envelope || c.Generation != 1 || c.AttemptID != envelope.AttemptID {
						extra++
					}
					seen[c.MessageID] = c
				}
			}
			missing := 0
			for id := range expected {
				if _, ok := seen[id]; !ok {
					missing++
				}
			}
			if duplicates+extra+missing != 0 {
				t.Fatalf("重复 %d、额外 %d、缺失 %d", duplicates, extra, missing)
			}
			persisted := 0
			rows, err := db.QueryContext(ctx, `SELECT message_id,owner,claim_generation,CAST(lease_until AS CHAR)
FROM outbox_events WHERE status='CLAIMED' AND lease_until>UTC_TIMESTAMP(6)`)
			requireOK(t, err)
			defer rows.Close()
			for rows.Next() {
				var id, owner, deadline string
				var gen int64
				requireOK(t, rows.Scan(&id, &owner, &gen, &deadline))
				if c, ok := seen[id]; ok {
					d, err := time.Parse("2006-01-02 15:04:05", deadline)
					requireOK(t, err)
					if c.Owner != owner || c.Generation != gen || !c.LeaseUntil.Equal(d) {
						t.Fatal(id, owner, gen, deadline)
					}
					persisted++
				}
			}
			requireOK(t, rows.Err())
			if persisted != round.count {
				t.Fatal(persisted)
			}
			record := map[string]any{"round": round.name, "generated": len(expected), "eligible": len(due), "unique": len(seen),
				"generation_fixture_seconds": generationSeconds, "claim_seconds": elapsed.Seconds(), "claim_per_second": float64(len(seen)) / elapsed.Seconds(),
				"workers": round.workers, "batch": round.batch, "pool": round.workers, "connections": connectionIDs, "stats": totals,
				"pool_wait_count": after.WaitCount - before.WaitCount, "pool_wait_ms": (after.WaitDuration - before.WaitDuration).Milliseconds(),
				"mysql_before": metricsBefore, "mysql_after": metricsAfter, "explain": json.RawMessage(plan), "explain_analyze": actualPlan, "lock_snapshot": heldLocks, "duplicates": duplicates, "missing": missing, "extra": extra}
			data, err := json.MarshalIndent(record, "", "  ")
			requireOK(t, err)
			requireOK(t, os.WriteFile(filepath.Join(os.Getenv("TASKMESH_OUTBOX_EVIDENCE"), round.name+".json"), data, 0600))
			t.Logf("认领 %d，%.1f/s，%+v", len(seen), float64(len(seen))/elapsed.Seconds(), totals)
		})
	}
}

func explainScan(t *testing.T, ctx context.Context, db *sql.DB, batch int) (string, string) {
	t.Helper()
	definition, err := os.ReadFile("../../../sql/mysql/outbox.sql")
	requireOK(t, err)
	sqlStart := len("-- name: ScanDueOutbox :many\n")
	var plan, actual string
	// SQL 文件以 LF 保存，兼容 Git 在 Windows 的 CRLF checkout。
	sqlText := string(definition)
	sqlText = strings.ReplaceAll(sqlText, "\r\n", "\n")
	query, _, _ := strings.Cut(sqlText[sqlStart:], ";")
	requireOK(t, db.QueryRowContext(ctx, "EXPLAIN FORMAT=JSON "+query, batch).Scan(&plan))
	requireOK(t, db.QueryRowContext(ctx, "EXPLAIN ANALYZE "+query, batch).Scan(&actual))
	return plan, actual
}

func lockMetrics(t *testing.T, ctx context.Context, db *sql.DB) map[string]int64 {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SHOW GLOBAL STATUS WHERE Variable_name IN
 ('Innodb_row_lock_waits','Innodb_row_lock_time','Innodb_deadlocks')`)
	requireOK(t, err)
	defer rows.Close()
	stats := map[string]int64{}
	for rows.Next() {
		var key string
		var value int64
		requireOK(t, rows.Scan(&key, &value))
		stats[key] = value
	}
	requireOK(t, rows.Err())
	requireOK(t, rows.Close())
	var deadlocks int64
	requireOK(t, db.QueryRowContext(ctx, "SELECT COUNT FROM information_schema.innodb_metrics WHERE NAME='lock_deadlocks'").Scan(&deadlocks))
	stats["lock_deadlocks"] = deadlocks
	return stats
}

// 在计时外观察正式锁定查询实际持有的锁类型和数量。
func inspectClaimLocks(t *testing.T, ctx context.Context, db *sql.DB, batch int) []string {
	t.Helper()
	candidates, err := mysqlquery.New(db).ScanDueOutbox(ctx, int32(batch))
	requireOK(t, err)
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	requireOK(t, err)
	defer tx.Rollback()
	q := mysqlquery.New(tx)
	var stats ClaimStats
	requireOK(t, lockParents(ctx, q, candidates, &stats))
	ids := make([]string, 0, len(candidates))
	for _, c := range candidates {
		ids = append(ids, c.MessageID)
	}
	claimed, err := q.LockDueOutbox(ctx, ids)
	requireOK(t, err)
	if len(claimed) != len(ids) {
		t.Fatalf("锁采样范围 %d/%d", len(claimed), len(ids))
	}
	rows, err := tx.QueryContext(ctx, `SELECT OBJECT_NAME,COALESCE(INDEX_NAME,''),LOCK_MODE,COUNT(*)
 FROM performance_schema.data_locks WHERE THREAD_ID=PS_CURRENT_THREAD_ID()
 GROUP BY OBJECT_NAME,INDEX_NAME,LOCK_MODE ORDER BY OBJECT_NAME,INDEX_NAME,LOCK_MODE`)
	requireOK(t, err)
	defer rows.Close()
	var snapshot []string
	for rows.Next() {
		var table, index, mode string
		var count int
		requireOK(t, rows.Scan(&table, &index, &mode, &count))
		snapshot = append(snapshot, fmt.Sprintf("%s %s %s %d", table, index, mode, count))
	}
	requireOK(t, rows.Err())
	return snapshot
}
