package session

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"google.golang.org/grpc/codes"
)

func TestControlledResourceStopOrder(t *testing.T) {
	ctx, db, dir := real(t)
	service := New(db)
	c := client(t, serveFixture(t, ctx, service))
	reg := request("wp2-stop-order", 1)
	live, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	keepWP3Lease(t, ctx, c, reg, live)
	id := authIdentity(reg, live)
	planner := generation.New(db)
	cat := scheduler.New(db)
	var facts []jobstop.Fact
	for i, source := range []string{"OPERATOR", "PLANNER"} {
		cap := strings.ToLower(source)
		e := generation.EnvironmentPlan{ResourceType: controlledResource, Capability: cap, Source: "CI", Versions: []string{"asset-v1"}}
		p := generation.Plan{Environments: []generation.EnvironmentPlan{e, e}}
		job, err := planner.Accept(ctx, "resource-order", source, p)
		must(t, err)
		must(t, planner.Initialize(ctx, job, p, 1))
		first, err := planner.Claim(ctx, job, "planner", time.Minute)
		must(t, err)
		must(t, planner.Generate(ctx, first))
		required, err := planner.Claim(ctx, job, "planner", time.Minute)
		must(t, err)
		env := envID(t, ctx, db, job)
		rid, err := cat.RegisterResource(ctx, cap, controlledResource, cap, id.ExecutorId)
		must(t, err)
		must(t, cat.SetHealth(ctx, rid, "HEALTHY"))
		report, key := boundResource(t, ctx, db, c, id, job, env, rid, int64(i+1))
		_, err = c.AccessResource(ctx, key)
		must(t, err)
		key.Renew = true
		lock, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		must(t, err)
		defer lock.Rollback()
		var locked int64
		must(t, lock.QueryRowContext(ctx, "SELECT id FROM environment_resources WHERE id=? FOR UPDATE", rid).Scan(&locked))
		renewal := make(chan error, 1)
		go func() { _, err := c.AccessResource(ctx, key); renewal <- err }()
		stopLockWaits(t, ctx, db, 1)
		type outcome struct {
			f   jobstop.Fact
			err error
		}
		stopped := make(chan outcome, 1)
		go func() {
			var x outcome
			if source == "PLANNER" {
				x.f, x.err = planner.FailPermanently(ctx, job, "stop-order", "failed required batch", &required)
			} else {
				x.f, x.err = jobstop.New(db).Cancel(ctx, job, "stop-order", "operator request")
			}
			stopped <- x
		}()
		stopLockWaits(t, ctx, db, 2)
		must(t, lock.Rollback())
		must(t, <-renewal)
		stoppedFact := <-stopped
		must(t, stoppedFact.err)
		_, err = c.AccessResource(ctx, key)
		expectControl(t, err, codes.FailedPrecondition)
		x := report.Report
		receipt := &pb.CommandReceipt{Session: id, MessageId: x.MessageId, ExecutionUnitId: x.ExecutionUnitId, AttemptId: x.AttemptId,
			OriginalEpoch: x.OriginalEpoch, JournalSeq: int64(i + 1), BodySha256: x.CommandSha256}
		_, err = c.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: receipt, RequestId: fmt.Sprintf("%032x", x.AttemptId)})
		expectControl(t, err, codes.FailedPrecondition)
		_, err = c.ReportExecution(ctx, report)
		must(t, err)
		_, err = c.ReportStopEvidence(ctx, safetyRequest(t, id, safetyFact(x)))
		must(t, err)
		must(t, service.settleControlledResource(ctx, job, env, rid))
		var released bool
		must(t, db.QueryRowContext(ctx, "SELECT state='AVAILABLE' AND environment_run_id IS NULL FROM environment_resources WHERE id=?", rid).Scan(&released))
		if !released {
			t.Fatal("stopped resource with complete evidence did not settle")
		}
		facts = append(facts, stoppedFact.f)
	}
	evidence(t, dir, "wp2-stop-order", facts)
}
