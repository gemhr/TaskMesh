package session

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
)

func TestSchedulerWP1StopOrder(t *testing.T) {
	ctx, db, dir := real(t)
	c := client(t, serveFixture(t, ctx, New(db)))
	reg := request("stage9-stop-order", 1)
	s, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	keepWP3Lease(t, ctx, c, reg, s)
	g := generation.New(db)
	sched := scheduler.New(db)
	var facts []jobstop.Fact
	for _, source := range []string{"OPERATOR", "PLANNER"} {
		job, _ := versionPlan(t, ctx, db, "commit-order-"+source, "order", 41, false)
		complete, e := g.Claim(ctx, job, "planner", time.Minute)
		must(t, e)
		must(t, g.Generate(ctx, complete))
		failure, e := g.Claim(ctx, job, "planner", time.Minute)
		must(t, e)
		env := envID(t, ctx, db, job)
		resource := addResource(t, ctx, db, "order-"+source, "order", reg.ExecutorId, "HEALTHY")
		guard, e := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		must(t, e)
		defer guard.Rollback()
		var locked int64
		must(t, guard.QueryRowContext(ctx, "SELECT id FROM environment_runs WHERE id=? FOR UPDATE", env).Scan(&locked))
		bound := make(chan error, 1)
		go func() {
			_, e := sched.Allocate(ctx, scheduler.Candidate{Job: job, Environment: env, Resource: resource, Executor: reg.ExecutorId, Epoch: s.SessionEpoch})
			bound <- e
		}()
		stopLockWaits(t, ctx, db, 1)
		type answer struct {
			fact jobstop.Fact
			err  error
		}
		stopped := make(chan answer, 1)
		go func() {
			var r answer
			if source == "OPERATOR" {
				r.fact, r.err = jobstop.New(db).Cancel(ctx, job, "race", "T4 owns earlier Job lock")
			} else {
				r.fact, r.err = g.FailPermanently(ctx, job, "race", "required next batch failed", &failure)
			}
			stopped <- r
		}()
		stopLockWaits(t, ctx, db, 2)
		must(t, guard.Rollback())
		must(t, <-bound)
		stoppedResult := <-stopped
		must(t, stoppedResult.err)
		var n int
		must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM resource_leases l JOIN job_stops j ON j.job_id=?
 WHERE l.resource_id=? AND l.allocated_at<=j.accepted_at`, job, resource).Scan(&n))
		if n != 1 || stoppedResult.fact.Source != source {
			t.Fatal(fmt.Sprint(n, stoppedResult.fact))
		}
		facts = append(facts, stoppedResult.fact)
	}
	evidence(t, dir, "resource-stop-order", facts)
}
