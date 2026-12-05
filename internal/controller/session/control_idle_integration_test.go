package session

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
)

func TestStage10BoundedControl(t *testing.T) {
	ctx, db, dir := real(t)
	first := client(t, serveFixture(t, ctx, New(db)))
	second := client(t, serveFixture(t, ctx, New(db)))
	reg := request("stage10-control-history", 1)
	session, err := first.RegisterExecutor(ctx, reg)
	must(t, err)
	id := authIdentity(reg, session)
	firstJob := planCommands(t, ctx, db, id.ExecutorId, "stage10-first-history", 1)
	attempt := func(job int64) int64 {
		t.Helper()
		var result int64
		must(t, db.QueryRowContext(ctx, `SELECT a.id FROM execution_attempts a
 JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?`, job).Scan(&result))
		return result
	}

	firstID := attempt(firstJob)
	head := &pb.ExecutionControlRequest{Session: id, BoundedScan: true, Limit: 1, PriorityAttemptIds: []int64{firstID}}
	empty, err := first.GetExecutionControl(ctx, head)
	must(t, err)
	if empty.ThroughAttemptId != firstID || empty.NextAfterAttemptId != 0 || len(empty.Intents)+len(empty.PriorityIntents) != 0 {
		t.Fatal(empty)
	}
	var explain string
	must(t, db.QueryRowContext(ctx, "EXPLAIN ANALYZE "+emptyControlQuery, id.ExecutorId, 2, 2, 2, id.InstanceId, id.ExecutorId).Scan(&explain))
	laterJob := planCommands(t, ctx, db, id.ExecutorId, "stage10-later-history", 1)
	laterID := attempt(laterJob)
	sparse, err := first.GetExecutionControl(ctx, &pb.ExecutionControlRequest{Session: id, BoundedScan: true, Limit: 1})
	must(t, err)
	if sparse.ThroughAttemptId != laterID || sparse.NextAfterAttemptId != firstID || len(sparse.Intents) != 0 {
		t.Fatal(sparse)
	}
	stop, err := jobstop.New(db).Cancel(ctx, laterJob, "stage10-priority", "priority outside current page")
	must(t, err)
	committed := time.Now()
	head.PriorityAttemptIds = []int64{laterID}
	// 首次读取应答丢弃。切换实例后重复请求应看到同一持久停止事实。
	_, err = first.GetExecutionControl(ctx, head)
	must(t, err)
	page, err := second.GetExecutionControl(ctx, head)
	must(t, err)
	discovery := time.Since(committed)
	if page.ThroughAttemptId != laterID || page.NextAfterAttemptId != firstID || len(page.Intents) != 0 ||
		len(page.PriorityIntents) != 1 || page.PriorityIntents[0].StopRequestId != stop.RequestID {
		t.Fatal(page)
	}
	tail, err := second.GetExecutionControl(ctx, &pb.ExecutionControlRequest{
		Session: id, BoundedScan: true, Limit: 1, ThroughAttemptId: page.ThroughAttemptId, AfterAttemptId: page.NextAfterAttemptId,
	})
	must(t, err)
	if tail.NextAfterAttemptId != 0 || len(tail.Intents) != 1 || tail.Intents[0].AttemptId != laterID {
		t.Fatal(tail)
	}
	evidence(t, dir, "bounded-control", map[string]any{"priority_attempt": laterID, "first_cursor": firstID,
		"stop": stop, "response_replay_two_instances_us": discovery.Microseconds(), "explain_analyze": explain})
}

func TestStage10ControlSnapshotStopCommit(t *testing.T) {
	ctx, db, dir := real(t)
	first := client(t, serveFixture(t, ctx, New(db)))
	second := client(t, serveFixture(t, ctx, New(db)))
	gen := generation.New(db)
	results := map[string]jobstop.Fact{}
	for _, source := range []string{"OPERATOR", "PLANNER"} {
		reg := request("stage10-snapshot-"+strings.ToLower(source), 1)
		session, err := first.RegisterExecutor(ctx, reg)
		must(t, err)
		plan := generation.Plan{ExecutorID: reg.ExecutorId, Items: []string{"1", "2"}}
		job, err := gen.Accept(ctx, "stage10-snapshot", source, plan)
		must(t, err)
		must(t, gen.Initialize(ctx, job, plan, 1))
		initial, err := gen.Claim(ctx, job, "snapshot", time.Minute)
		must(t, err)
		must(t, gen.Generate(ctx, initial))
		pending, err := gen.Claim(ctx, job, "snapshot", time.Minute)
		must(t, err)

		var attempt int64
		must(t, db.QueryRowContext(ctx, `SELECT a.id FROM execution_attempts a
 JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?`, job).Scan(&attempt))
		head := &pb.ExecutionControlRequest{Session: authIdentity(reg, session), BoundedScan: true, Limit: 1, PriorityAttemptIds: []int64{attempt}}
		guard, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		must(t, err)
		defer guard.Rollback()
		var locked int64
		must(t, guard.QueryRowContext(ctx, "SELECT id FROM jobs WHERE id=? FOR SHARE", job).Scan(&locked))
		type stopResult struct {
			fact jobstop.Fact
			err  error
		}
		done := make(chan stopResult, 1)
		go func() {
			if source == "PLANNER" {
				fact, err := gen.FailPermanently(ctx, job, source, "snapshot test", &pending)
				done <- stopResult{fact, err}
				return
			}
			fact, err := jobstop.New(db).Cancel(ctx, job, source, "snapshot test")
			done <- stopResult{fact, err}
		}()
		stopLockWaits(t, ctx, db, 1)
		old, err := first.GetExecutionControl(ctx, head)
		must(t, err)
		if old.ThroughAttemptId != attempt || len(old.Intents)+len(old.PriorityIntents) != 0 {
			t.Fatal(old)
		}
		must(t, guard.Commit())
		stop := <-done
		must(t, stop.err)
		fresh, err := second.GetExecutionControl(ctx, head)
		must(t, err)
		if fresh.ThroughAttemptId != attempt || len(fresh.Intents) != 1 || len(fresh.PriorityIntents) != 1 ||
			fresh.Intents[0].StopRequestId != stop.fact.RequestID || fresh.Intents[0].Source != source ||
			fresh.PriorityIntents[0].StopRequestId != stop.fact.RequestID {
			t.Fatal(fresh, stop.fact)
		}
		results[source] = stop.fact
	}
	evidence(t, dir, "wp4-control-snapshot-stop-commit", results)
}
