package generation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/mysql"
)

func TestProjectedManifestPreservesPlanReferences(t *testing.T) {
	ctx, setup := integration(t)
	plan := Plan{ExecutorID: "audit-node-7", Items: []string{"asset:v7:z99", "资产:v2:a4", "asset:v7:z99", "rev/11#beta", "ref:2"}}
	_, err := setup.db.ExecContext(ctx, `INSERT INTO executor_nodes(id,session_epoch,lease_until,capabilities)
 VALUES (?,7,TIMESTAMPADD(HOUR,1,UTC_TIMESTAMP(6)),'INDEPENDENT')
 ON DUPLICATE KEY UPDATE session_epoch=7,lease_until=TIMESTAMPADD(HOUR,1,UTC_TIMESTAMP(6))`, plan.ExecutorID)
	must(t, err)
	key := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	invalid := Plan{ExecutorID: "audit_Node", Items: plan.Items}
	if _, err := setup.Accept(ctx, "integration", key, invalid); err == nil {
		t.Fatal("不符合定向队列约束的 Executor ID 被受理")
	}
	job, err := setup.Accept(ctx, "integration", key, plan)
	must(t, err)
	must(t, setup.Initialize(ctx, job, plan, 2))
	want, digest, err := snapshot(plan)
	must(t, err)
	first, err := setup.Claim(ctx, job, "before-restart", time.Minute)
	must(t, err)
	must(t, setup.Generate(ctx, first))
	must(t, setup.db.Close())

	// 用新连接池和无原请求的服务实例恢复。
	cfg, err := mysql.FromEnv()
	must(t, err)
	db, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer db.Close()
	resumed := New(db)
	stats, err := resumed.GenerateJob(ctx, nil, job, PipelineOptions{Workers: 2, QueueCapacity: 1, Lease: time.Second})
	must(t, err)
	if stats.SnapshotBytes != 0 || stats.MetadataReads != 2 {
		t.Fatalf("恢复没有命中两个待生成批次的投影路径: %+v", stats)
	}
	assertRows(t, ctx, resumed, job, 5, 3)
	rows, err := db.QueryContext(ctx, `SELECT u.plan_key,u.batch_no,u.id,a.id,a.executor_id,a.executor_session_epoch,
 o.message_id,o.envelope,m.snapshot,m.digest FROM execution_units u
 JOIN execution_attempts a ON a.id=u.current_attempt_id AND a.execution_unit_id=u.id
 JOIN outbox_events o ON o.attempt_id=a.id AND o.status='PENDING'
 JOIN manifests m ON m.job_id=u.job_id WHERE u.job_id=? ORDER BY u.plan_key`, job)
	must(t, err)
	defer rows.Close()
	var unitIDs, attemptIDs []int64
	for rows.Next() {
		var ordinal, batch int
		var unit, attempt, epoch int64
		var node, message, storedDigest string
		var raw, saved []byte
		must(t, rows.Scan(&ordinal, &batch, &unit, &attempt, &node, &epoch, &message, &raw, &saved, &storedDigest))
		var envelope Envelope
		must(t, json.Unmarshal(raw, &envelope))
		var savedPlan Plan
		must(t, json.Unmarshal(saved, &savedPlan))
		canonical, _, err := snapshot(savedPlan)
		must(t, err)
		index := len(unitIDs)
		if index >= len(plan.Items) || ordinal != index || batch != index/2 || node != plan.ExecutorID || epoch != 7 ||
			!bytes.Equal(canonical, want) || storedDigest != digest ||
			envelope != (Envelope{Version: 1, Kind: "EXECUTE", MessageID: fmt.Sprintf("execute-%d", attempt), UnitID: unit,
				AttemptID: attempt, ExecutorID: node, Epoch: epoch, ManifestID: job, Digest: digest, PlanKey: ordinal}) ||
			message != envelope.MessageID || savedPlan.Items[envelope.PlanKey] != plan.Items[index] {
			t.Fatalf("非默认计划第 %d 项的持久引用或信封不正确", index)
		}
		unitIDs, attemptIDs = append(unitIDs, unit), append(attemptIDs, attempt)
	}
	must(t, rows.Err())
	if len(unitIDs) != len(plan.Items) {
		t.Fatalf("对账 %d 项", len(unitIDs))
	}
	_, err = db.ExecContext(ctx, "UPDATE execution_units SET current_attempt_id=? WHERE id=?", attemptIDs[1], unitIDs[0])
	if err == nil {
		t.Fatal("数据库允许引用别的 Unit 的当前 Attempt")
	}
}

func integration(t *testing.T) (context.Context, *Service) {
	t.Helper()
	if os.Getenv("TASKMESH_GENERATION_INTEGRATION") != "1" {
		t.Skip("需要独立 MySQL 验证库")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	cfg, err := mysql.FromEnv()
	must(t, err)
	cfg.InterpolateParams = true
	db, err := mysql.Open(ctx, cfg)
	must(t, err)
	t.Cleanup(func() { db.Close() })
	_, err = db.ExecContext(ctx, `INSERT INTO executor_nodes(id,session_epoch,lease_until,capabilities)
 VALUES ('integration-executor',1,TIMESTAMPADD(HOUR,1,UTC_TIMESTAMP(6)),'INDEPENDENT')
 ON DUPLICATE KEY UPDATE lease_until=TIMESTAMPADD(HOUR,1,UTC_TIMESTAMP(6))`)
	must(t, err)
	return ctx, New(db)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func fixture(t *testing.T, ctx context.Context, s *Service, n, batch int) (int64, Plan, string) {
	t.Helper()
	key := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	plan := Plan{ExecutorID: "integration-executor", Items: make([]string, n)}
	for i := range plan.Items {
		plan.Items[i] = fmt.Sprintf("asset:v1:%d", i)
	}
	job, err := s.Accept(ctx, "integration", key, plan)
	must(t, err)
	must(t, s.Initialize(ctx, job, plan, batch))
	return job, plan, key
}

func TestGenerationRangesAndIdempotency(t *testing.T) {
	ctx, s := integration(t)
	for _, n := range []int{1, 5} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			job, plan, key := fixture(t, ctx, s, n, 2)
			same, err := s.Accept(ctx, "integration", key, plan)
			must(t, err)
			if same != job {
				t.Fatal("相同请求生成多个 Job")
			}
			must(t, s.Initialize(ctx, job, plan, 1))
			original := plan.Items[0]
			plan.Items[0] = "asset:changed"
			if _, err = s.Accept(ctx, "integration", key, plan); !errors.Is(err, ErrConflict) {
				t.Fatalf("冲突请求: %v", err)
			}
			batches := 1 + (n-1)/2
			for i := 0; i < batches; i++ {
				claim, err := s.Claim(ctx, job, "worker", time.Minute)
				must(t, err)
				must(t, s.Generate(ctx, claim))
				must(t, s.Generate(ctx, claim))
				progress, err := s.CheckComplete(ctx, job)
				must(t, err)
				if (progress == Complete) != (i == batches-1) {
					t.Fatalf("第 %d 批进度 %s", i, progress)
				}
			}
			progress, err := s.CheckComplete(ctx, job)
			must(t, err)
			if progress != Complete {
				t.Fatal(progress)
			}
			if _, err = s.Claim(ctx, job, "worker", time.Minute); !errors.Is(err, ErrNoBatch) {
				t.Fatalf("DONE 可重复认领: %v", err)
			}
			var first string
			must(t, s.db.QueryRowContext(ctx, `SELECT JSON_UNQUOTE(JSON_EXTRACT(snapshot,'$.items[0]')) FROM manifests WHERE job_id=?`, job).Scan(&first))
			if first != original {
				t.Fatal("快照发生漂移")
			}
			assertRows(t, ctx, s, job, n, batches)
		})
	}
}

func TestConcurrentClaimAndExpiredOwner(t *testing.T) {
	ctx, s := integration(t)
	job, plan, key := fixture(t, ctx, s, 2, 2)
	type outcome struct {
		claim Claim
		err   error
	}
	results := make(chan outcome, 2)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, owner := range []string{"a", "b"} {
		wg.Go(func() {
			<-start
			same, err := s.Accept(ctx, "integration", key, plan)
			if err != nil || same != job {
				results <- outcome{err: fmt.Errorf("并发幂等受理: %d %v", same, err)}
				return
			}
			claim, err := s.Claim(ctx, job, owner, time.Minute)
			results <- outcome{claim, err}
		})
	}
	close(start)
	wg.Wait()
	close(results)
	var winner Claim
	accepted := 0
	for result := range results {
		if result.err == nil {
			winner = result.claim
			accepted++
			continue
		}
		if !errors.Is(result.err, ErrNoBatch) {
			t.Fatal(result.err)
		}
	}
	if accepted != 1 {
		t.Fatalf("有效认领数: %d", accepted)
	}
	_, err := s.db.ExecContext(ctx, "UPDATE job_batches SET lease_until=UTC_TIMESTAMP(6) WHERE job_id=?", job)
	must(t, err)
	replacement, err := s.Claim(ctx, job, "replacement", time.Minute)
	must(t, err)
	if replacement.Generation != winner.Generation+1 {
		t.Fatal("认领代次未递增")
	}
	if err = s.Generate(ctx, winner); !errors.Is(err, ErrClaim) {
		t.Fatalf("旧认领写入: %v", err)
	}
	assertRows(t, ctx, s, job, 0, 0)
	must(t, s.Generate(ctx, replacement))
	assertRows(t, ctx, s, job, 2, 1)
}

func TestGenerationRollbackAndStop(t *testing.T) {
	ctx, s := integration(t)
	job, _, _ := fixture(t, ctx, s, SQLChunk+2, SQLChunk+2)
	claim, err := s.Claim(ctx, job, "worker", time.Minute)
	must(t, err)
	// 第一个分块已完整写入，第二个分块更新指针后由实际 Outbox INSERT 触发错误。
	_, err = s.db.ExecContext(ctx, fmt.Sprintf("ALTER TABLE outbox_events ADD CONSTRAINT wp1_reject_outbox CHECK (command_kind <> 'EXECUTE' OR JSON_EXTRACT(envelope,'$.plan_key') <> %d OR JSON_EXTRACT(envelope,'$.manifest_id') <> %d)", SQLChunk+1, job))
	must(t, err)
	t.Cleanup(func() { _, _ = s.db.Exec("ALTER TABLE outbox_events DROP CHECK wp1_reject_outbox") })
	if err = s.Generate(ctx, claim); err == nil {
		t.Fatal("应在写入 Outbox 时失败")
	}
	assertRows(t, ctx, s, job, 0, 0)
	_, err = s.db.ExecContext(ctx, "ALTER TABLE outbox_events DROP CHECK wp1_reject_outbox")
	must(t, err)
	injected := errors.New("DONE 更新后、Commit 前失败")
	if err = s.generate(ctx, claim, func() error { return injected }, nil); !errors.Is(err, injected) {
		t.Fatal(err)
	}
	assertRows(t, ctx, s, job, 0, 0)
	must(t, s.Generate(ctx, claim))
	must(t, s.Generate(ctx, claim))
	assertRows(t, ctx, s, job, SQLChunk+2, 1)

	stopped, _, _ := fixture(t, ctx, s, 1, 1)
	old, err := s.Claim(ctx, stopped, "worker", time.Minute)
	must(t, err)
	_, err = s.db.ExecContext(ctx, "UPDATE jobs SET status='FAILING',stop_reason='fixture T11' WHERE id=?", stopped)
	must(t, err)
	if err = s.Generate(ctx, old); !errors.Is(err, ErrStopped) {
		t.Fatal(err)
	}
	progress, err := s.CheckComplete(ctx, stopped)
	must(t, err)
	if progress != Failed {
		t.Fatal(progress)
	}
	assertRows(t, ctx, s, stopped, 0, 0)
}

func assertRows(t *testing.T, ctx context.Context, s *Service, job int64, want, done int) {
	t.Helper()
	var units, attempts, outbox, batches int
	err := s.db.QueryRowContext(ctx, `SELECT
 (SELECT COUNT(*) FROM execution_units WHERE job_id=?),
 (SELECT COUNT(*) FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?),
 (SELECT COUNT(*) FROM outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?),
 (SELECT COUNT(*) FROM job_batches WHERE job_id=? AND status='DONE')`, job, job, job, job).Scan(&units, &attempts, &outbox, &batches)
	must(t, err)
	if units != want || attempts != want || outbox != want || batches != done {
		t.Fatalf("实际 unit/attempt/outbox/done: %d/%d/%d/%d", units, attempts, outbox, batches)
	}
}

func TestGenerationMapsNonConsecutiveIDs(t *testing.T) {
	ctx, service := integration(t)
	service.db.SetMaxOpenConns(1)
	_, err := service.db.ExecContext(ctx, "SET SESSION auto_increment_increment=3")
	must(t, err)
	job, _, _ := fixture(t, ctx, service, SQLChunk+2, SQLChunk+2)
	claim, err := service.Claim(ctx, job, "id-mapping", time.Minute)
	must(t, err)
	must(t, service.Generate(ctx, claim))
	rows, err := service.db.QueryContext(ctx, `SELECT u.plan_key,u.id,a.id,o.message_id
 FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id AND a.execution_unit_id=u.id
 JOIN outbox_events o ON o.attempt_id=a.id
 WHERE u.job_id=? AND JSON_EXTRACT(o.envelope,'$.execution_unit_id')=u.id
 AND JSON_EXTRACT(o.envelope,'$.attempt_id')=a.id AND JSON_EXTRACT(o.envelope,'$.plan_key')=u.plan_key
 ORDER BY u.plan_key`, job)
	must(t, err)
	defer rows.Close()
	index := 0
	var prevUnit, prevAttempt int64
	for rows.Next() {
		var key int
		var unit, attempt int64
		var message string
		must(t, rows.Scan(&key, &unit, &attempt, &message))
		if key != index || message != fmt.Sprintf("execute-%d", attempt) || (index > 0 && (unit-prevUnit < 3 || attempt-prevAttempt < 3)) {
			t.Fatalf("非连续 ID 映射错误: %d/%d/%d/%s", key, unit, attempt, message)
		}
		index++
		prevUnit, prevAttempt = unit, attempt
	}
	must(t, rows.Err())
	if index != SQLChunk+2 {
		t.Fatalf("关联记录数 %d", index)
	}
}
