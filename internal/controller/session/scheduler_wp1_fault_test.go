package session

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
)

func TestSchedulerWP1Fault(t *testing.T) {
	ctx, db, dir := real(t)
	cfg, err := mysql.FromEnv()
	must(t, err)
	cfg.User, cfg.Password = "root", os.Getenv("TASKMESH_MYSQL_ROOT_PASSWORD")
	root, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer root.Close()
	rpc := client(t, serveFixture(t, ctx, New(db)))
	r := request("stage9-wp1-fault", 1)
	s, err := rpc.RegisterExecutor(ctx, r)
	must(t, err)
	keepWP3Lease(t, ctx, rpc, r, s)
	job, _ := versionPlan(t, ctx, db, "fault", "fault", 1, true)
	environment := envID(t, ctx, db, job)
	id := addResource(t, ctx, db, "fault", "fault", r.ExecutorId, "UNHEALTHY")
	svc := scheduler.New(db)
	candidate := scheduler.Candidate{Job: job, Environment: environment, Resource: id, Executor: r.ExecutorId, Epoch: s.SessionEpoch}
	_, err = svc.Allocate(ctx, candidate)
	if !errors.Is(err, scheduler.ErrNoResource) {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, "UPDATE environment_resources SET health='HEALTHY' WHERE id=?", id)
	must(t, err)
	stale := candidate
	stale.Epoch++
	_, err = svc.Allocate(ctx, stale)
	if !errors.Is(err, scheduler.ErrNoResource) {
		t.Fatal(err)
	}
	conn, err := db.Conn(ctx)
	must(t, err)
	defer conn.Close()
	var named int
	must(t, conn.QueryRowContext(ctx, "SELECT GET_LOCK('tm_wp1_commit_gate',0)").Scan(&named))
	if named != 1 {
		t.Fatal(named)
	}
	_, err = root.ExecContext(ctx, fmt.Sprintf(`CREATE TRIGGER wp1_commit_gate BEFORE UPDATE ON environment_runs FOR EACH ROW
 BEGIN IF NEW.id=%d AND NEW.status='ACTIVE' THEN DO GET_LOCK('tm_wp1_commit_gate',10); END IF; END`, environment))
	must(t, err)
	first := startStopController(t, ctx, dir, "fault-before-commit")
	wait(t, ctx, 6*time.Second, func() bool {
		var active int
		must(t, root.QueryRowContext(ctx, `SELECT COUNT(*) FROM performance_schema.metadata_locks WHERE OBJECT_TYPE='USER LEVEL LOCK' AND LOCK_STATUS='PENDING'`).Scan(&active))
		return active > 0
	})
	first.kill(t)
	must(t, conn.QueryRowContext(ctx, "SELECT RELEASE_LOCK('tm_wp1_commit_gate')").Scan(&named))
	_, err = root.ExecContext(ctx, "DROP TRIGGER wp1_commit_gate")
	must(t, err)
	_, err = svc.Resolve(ctx, job, environment)
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	var before int
	must(t, db.QueryRowContext(ctx, "SELECT fencing_token FROM environment_resources WHERE id=?", id).Scan(&before))
	if before != 0 {
		t.Fatal(before)
	}
	second := startStopController(t, ctx, dir, "fault-after-commit")
	var binding scheduler.Binding
	wait(t, ctx, 8*time.Second, func() bool {
		var e error
		binding, e = svc.Resolve(ctx, job, environment)
		if errors.Is(e, sql.ErrNoRows) {
			return false
		}
		must(t, e)
		return true
	})
	second.kill(t)
	var disposition string
	must(t, db.QueryRowContext(ctx, "SELECT status FROM outbox_events WHERE message_id=?", binding.MessageID).Scan(&disposition))
	if disposition != "PENDING" && disposition != "CLAIMED" {
		t.Fatal(disposition)
	}
	brokerConn, err := broker.Dial(ctx, 5*time.Second)
	must(t, err)
	defer brokerConn.Close()
	ch, err := brokerConn.Channel()
	must(t, err)
	defer ch.Close()
	queue, err := broker.Declare(ch, r.ExecutorId)
	must(t, err)
	// 如果第一次尝试已收到 Return，保留观察，只在隔离实验中推进退避时间。
	_, err = db.ExecContext(ctx, "UPDATE outbox_events SET next_attempt_at=UTC_TIMESTAMP(6) WHERE status='PENDING' AND message_id=?", binding.MessageID)
	must(t, err)
	must(t, conn.QueryRowContext(ctx, "SELECT GET_LOCK('tm_wp1_dispatch_gate',0)").Scan(&named))
	if named != 1 {
		t.Fatal(named)
	}
	_, err = root.ExecContext(ctx, fmt.Sprintf(`CREATE TRIGGER wp1_dispatch_gate BEFORE UPDATE ON outbox_events FOR EACH ROW
 BEGIN IF NEW.message_id='%s' AND NEW.status='PUBLISHED' THEN DO GET_LOCK('tm_wp1_dispatch_gate',10); END IF; END`, binding.MessageID))
	must(t, err)
	third := startStopController(t, ctx, dir, "fault-during-publish")
	wait(t, ctx, 40*time.Second, func() bool {
		var active int
		must(t, root.QueryRowContext(ctx, `SELECT COUNT(*) FROM performance_schema.metadata_locks WHERE OBJECT_TYPE='USER LEVEL LOCK' AND LOCK_STATUS='PENDING'`).Scan(&active))
		return active > 0
	})
	routed, err := ch.QueueInspect(queue)
	must(t, err)
	if routed.Messages != 1 {
		t.Fatal(routed.Messages)
	}
	third.kill(t)
	must(t, conn.QueryRowContext(ctx, "SELECT RELEASE_LOCK('tm_wp1_dispatch_gate')").Scan(&named))
	_, err = root.ExecContext(ctx, "DROP TRIGGER wp1_dispatch_gate")
	must(t, err)
	startStopController(t, ctx, dir, "fault-resumed")
	wait(t, ctx, 40*time.Second, func() bool {
		var published bool
		must(t, db.QueryRowContext(ctx, "SELECT status='PUBLISHED' FROM outbox_events WHERE message_id=?", binding.MessageID).Scan(&published))
		return published
	})
	messages, err := ch.Consume(queue, "wp1-fault", false, false, false, false, nil)
	must(t, err)
	for range 2 {
		select {
		case msg, ok := <-messages:
			if !ok || msg.MessageId != binding.MessageID {
				t.Fatal(ok, msg.MessageId)
			}
			must(t, msg.Ack(false))
		case <-time.After(4 * time.Second):
			t.Fatal("recovered command not delivered")
		}
	}
	resolved, err := svc.Allocate(ctx, candidate)
	must(t, err)
	if resolved != binding || resolved.Token != 1 {
		t.Fatal(binding, resolved)
	}
	// 同一真实 Job 排他锁与生产 T4 竞争，停止事实完成后绝不能重新建立绑定。
	stopJob, _ := versionPlan(t, ctx, db, "fault-stop", "never-bound", 1, true)
	stopEnv := envID(t, ctx, db, stopJob)
	stop, err := jobstop.New(db).Cancel(ctx, stopJob, "stop", "after recovery")
	must(t, err)
	_, err = svc.Allocate(ctx, scheduler.Candidate{Job: stopJob, Environment: stopEnv, Resource: id, Executor: r.ExecutorId, Epoch: s.SessionEpoch})
	if !errors.Is(err, scheduler.ErrIneligible) {
		t.Fatal(err)
	}
	evidence(t, dir, "resource-fault", map[string]any{"before_commit_rollback_token": before, "durable_binding": binding, "outbox_at_kill": disposition, "recovered_message": binding.MessageID, "t9": stop, "controller": os.Getenv("TASKMESH_GRPC_ADDR"), "force_process_termination": true, "routed_before_settlement_crash": routed.Messages, "same_message_deliveries": 2})
}
