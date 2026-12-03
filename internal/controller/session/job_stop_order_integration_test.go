package session

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"google.golang.org/grpc/codes"
)

// 实际 T7 或 T8 持有 Job 共享锁后，在 Attempt 行等待。用 MySQL 等待图确认 T9
// 排在持锁事务后面，再放开 Attempt。最终用独立 SQL 读取持久事实。
func TestJobStopRealCommitOrder(t *testing.T) {
	ctx, db, dir := real(t)
	startStopController(t, ctx, dir, "stop-order-controller")
	c := client(t, os.Getenv("TASKMESH_GRPC_ADDR"))
	h := newStopHTTP(t)
	h.start(t, ctx, dir, "stop-order-api", true)
	reg := request("stage8-stop-order", 1)
	session, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	identity := authIdentity(reg, session)
	type order struct {
		First                      string
		Job, Attempt               int64
		WaitsBefore, WaitsWithStop int
		Stop                       jobstop.Fact
		Launch, ReportDigest       string
	}
	var result []order
	for i, kind := range []string{"T7", "T8"} {
		job := planCommands(t, ctx, db, reg.ExecutorId, "order-"+kind, 1)
		claims, _, err := outbox.New(db).ClaimBatch(ctx, "order-"+kind, 1, time.Minute)
		must(t, err)
		if len(claims) != 1 || claims[0].ManifestID != job {
			t.Fatal(claims)
		}
		r := wireReceipt(identity, claims[0], int64(i+1))
		authorize := &pb.AuthorizeStartRequest{Receipt: r, RequestId: fmt.Sprintf("%032x", r.AttemptId)}
		var submit func() error
		if kind == "T7" {
			d, e := c.RecordReceipt(ctx, r)
			must(t, e)
			if d.Kind != pb.ReceiptDecision_REGISTERED {
				t.Fatal(d)
			}
			submit = func() error { _, e := c.AuthorizeStart(ctx, authorize); return e }
		} else {
			report, e := prepareReport(ctx, c, identity, claims[0], int64(i+1))
			must(t, e)
			submit = func() error { _, e := c.ReportExecution(ctx, report); return e }
		}
		guard, err := db.BeginTx(ctx, nil)
		must(t, err)
		defer guard.Rollback()
		var attempt int64
		must(t, guard.QueryRowContext(ctx, "SELECT id FROM execution_attempts WHERE id=? FOR UPDATE", r.AttemptId).Scan(&attempt))
		first := make(chan error, 1)
		go func() { first <- submit() }()
		wait1 := stopLockWaits(t, ctx, db, 1)
		type reply struct {
			code int
			fact jobstop.Fact
			err  error
		}
		stop := make(chan reply, 1)
		go func() {
			code, f, e := h.post(ctx, http.DefaultClient, job, h.write, "txn-order", "ordered stop")
			stop <- reply{code: code, fact: f, err: e}
		}()
		wait2 := stopLockWaits(t, ctx, db, 2)
		must(t, guard.Rollback())
		must(t, <-first)
		stopped := <-stop
		must(t, stopped.err)
		if stopped.code != 202 {
			t.Fatal(stopped.code)
		}
		x := order{First: kind, Job: job, Attempt: attempt, WaitsBefore: wait1, WaitsWithStop: wait2, Stop: stopped.fact}
		var state string
		must(t, db.QueryRowContext(ctx, `SELECT g.launch_id,COALESCE(HEX(r.digest),''),j.status FROM execution_start_grants g
 JOIN execution_attempts a ON a.id=g.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id
 JOIN jobs j ON j.id=u.job_id LEFT JOIN execution_reports r ON r.attempt_id=a.id AND r.report_seq=1
 WHERE a.id=?`, attempt).Scan(&x.Launch, &x.ReportDigest, &state))
		if state != "CANCELLING" || x.Launch == "" || (x.ReportDigest != "") != (kind == "T8") {
			t.Fatal(x, state)
		}
		result = append(result, x)
	}
	evidence(t, dir, "concurrent-commit-order", result)
}

func stopLockWaits(t *testing.T, ctx context.Context, db *sql.DB, want int) int {
	t.Helper()
	var n int
	wait(t, ctx, time.Second, func() bool {
		var name string
		must(t, db.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE 'Innodb_row_lock_current_waits'").Scan(&name, &n))
		return n >= want
	})
	return n
}

func TestJobStopRealIdleControlTransition(t *testing.T) {
	ctx, db, dir := real(t)
	controlClient := client(t, serveFixture(t, ctx, New(db)))
	register := request("stage8-idle-transition", 1)
	session, err := controlClient.RegisterExecutor(ctx, register)
	must(t, err)
	identity := authIdentity(register, session)
	head := &pb.ExecutionControlRequest{Session: identity, BoundedScan: true, Limit: 1}
	empty, err := controlClient.GetExecutionControl(ctx, head)
	must(t, err)
	if empty.GetThroughAttemptId() != 0 || len(empty.GetIntents()) != 0 {
		t.Fatal(empty)
	}
	wrong := authIdentity(register, session)
	wrong.VolumeId = request("wrong-idle-volume", 1).VolumeId
	_, err = controlClient.GetExecutionControl(ctx, &pb.ExecutionControlRequest{Session: wrong, BoundedScan: true})
	expectControl(t, err, codes.PermissionDenied)
	job := planCommands(t, ctx, db, register.ExecutorId, "first-after-empty", 1)
	stop, err := jobstop.New(db).Cancel(ctx, job, "after-empty", "first attempt appeared after empty poll")
	must(t, err)
	page, err := controlClient.GetExecutionControl(ctx, head)
	must(t, err)
	if len(page.GetIntents()) != 1 || page.GetIntents()[0].GetJobId() != job || page.GetIntents()[0].GetStopRequestId() != stop.RequestID {
		t.Fatal(page)
	}
	// 隔离夹具推进数据库时钟条件，验证同卷接管后旧首页无授权。
	_, err = db.ExecContext(ctx, "UPDATE executor_nodes SET lease_until=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?", register.ExecutorId)
	must(t, err)
	successor := request(register.ExecutorId, 2)
	next, err := controlClient.RegisterExecutor(ctx, successor)
	must(t, err)
	_, err = controlClient.GetExecutionControl(ctx, head)
	expectControl(t, err, codes.FailedPrecondition)
	again, err := controlClient.GetExecutionControl(ctx, &pb.ExecutionControlRequest{Session: authIdentity(successor, next), BoundedScan: true})
	must(t, err)
	if next.GetSessionEpoch() != session.GetSessionEpoch()+1 || len(again.GetIntents()) != 1 || again.GetIntents()[0].GetStopRequestId() != stop.RequestID {
		t.Fatal(next, again)
	}
	evidence(t, dir, "wp4-idle-control", map[string]any{"empty_high_water": empty.GetThroughAttemptId(),
		"wrong_volume_rejected": true, "stale_epoch_rejected": true, "takeover_epoch": next.GetSessionEpoch(),
		"first_attempt": page.GetIntents()[0].GetAttemptId(), "stop": stop, "new_high_water": page.GetThroughAttemptId()})
}
