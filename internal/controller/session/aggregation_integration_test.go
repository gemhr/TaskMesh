package session

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"reflect"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/result"
)

func TestAggregationRealProjection(t *testing.T) {
	ctx, db, dir := real(t)
	c := client(t, serveFixture(t, ctx, New(db)))
	req := request("stage7-aggregation", 1)
	session, err := c.RegisterExecutor(ctx, req)
	must(t, err)
	id := authIdentity(req, session)
	job := planCommands(t, ctx, db, req.ExecutorId, "aggregation", 4)
	claims, _, err := outbox.New(db).ClaimBatch(ctx, "aggregation", 4, time.Minute)
	must(t, err)
	if len(claims) != 4 {
		t.Fatal(len(claims))
	}
	var submitted []*pb.ReportExecutionRequest
	for k, claim := range claims[:3] {
		r, err := prepareReport(ctx, c, id, claim, int64(k+1))
		must(t, err)
		switch k {
		case 1, 2:
			r = resubmit(t, r, func(x *pb.ExecutionReport) {
				item := result.ExecutionResult{Outcome: "EXIT_FAILED", ExitCode: 7, EndedUS: x.StartedUs + 1000, GroupStopped: true}
				if k == 2 {
					item.Outcome = "TIMEOUT"
					item.ExitCode = -1
				}
				x.ResultBody, _ = json.Marshal(item)
				digest := sha256.Sum256(x.ResultBody)
				x.ResultSha256 = digest[:]
			})
		}
		_, err = c.ReportExecution(ctx, r)
		must(t, err)
		replay, err := c.ReportExecution(ctx, r)
		must(t, err)
		if !replay.Replayed {
			t.Fatal(replay)
		}
		submitted = append(submitted, r)
	}
	q := aggregation.New(db)
	p, err := q.Progress(ctx, job)
	must(t, err)
	if !p.GenerationComplete || !p.PlanningClosed || p.ExecutionSettled || p.Planned != 4 || p.Generated != 4 || p.SettledResults != 3 || p.Success != 1 || p.Failed != 2 || p.Waiting != 1 || p.SafetyPending != 4 {
		t.Fatal(p)
	}
	page, err := q.Units(ctx, job, -1, 1)
	must(t, err)
	if page.NextAfter == nil || *page.NextAfter != 0 || len(page.Items) != 1 {
		t.Fatal(page)
	}
	rest, err := q.Units(ctx, job, *page.NextAfter, 3)
	must(t, err)
	if len(rest.Items) != 3 || rest.NextAfter != nil {
		t.Fatal(rest)
	}
	old := submitted[0].Report
	tx, err := db.BeginTx(ctx, nil)
	must(t, err)
	defer tx.Rollback()
	// 隔离夹具建立还未交付自动改派的前置状态。
	_, err = tx.ExecContext(ctx, "UPDATE jobs SET status='CANCELLING',stop_reason='fixture stop',generated_at=NULL WHERE id=?", job)
	must(t, err)
	newRow, err := tx.ExecContext(ctx, `INSERT INTO execution_attempts(execution_unit_id,attempt_no,executor_id,executor_session_epoch,status)
 VALUES (?,2,?,1,'ASSIGNED')`, old.ExecutionUnitId, req.ExecutorId)
	must(t, err)
	next, err := newRow.LastInsertId()
	must(t, err)
	_, err = tx.ExecContext(ctx, "UPDATE execution_units SET current_attempt_id=?,status='DISPATCHED' WHERE id=?", next, old.ExecutionUnitId)
	must(t, err)
	during, err := q.Progress(ctx, job)
	must(t, err)
	if !reflect.DeepEqual(during, p) {
		t.Fatal(p, during)
	}
	must(t, tx.Commit())
	_, err = c.ReportExecution(ctx, submitted[0])
	must(t, err)
	observed, err := q.Progress(ctx, job)
	must(t, err)
	if observed.GenerationComplete || observed.ExecutionSettled || observed.Status != "CANCELLING" || observed.StopReason != "fixture stop" || observed.SettledResults != 2 || observed.Success != 0 {
		t.Fatal(observed)
	}
	h, err := q.Attempts(ctx, job, old.ExecutionUnitId, 0, 2)
	must(t, err)
	if len(h.Items) != 2 || h.Items[0].Outcome != "SUCCESS" || h.Items[1].Outcome != "" || *h.Items[0].CurrentAttemptID != next {
		t.Fatal(h)
	}
	var independent int64
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_reports r
 WHERE EXISTS(SELECT 1 FROM execution_units u WHERE u.current_attempt_id=r.attempt_id AND u.job_id=?)`, job).Scan(&independent))
	if independent != observed.SettledResults {
		t.Fatal(independent, observed)
	}
	g := generation.New(db)
	plan := generation.Plan{ExecutorID: req.ExecutorId, Items: []string{"first", "not-generated"}}
	openJob, err := g.Accept(ctx, "aggregation", "partial-generation", plan)
	must(t, err)
	must(t, g.Initialize(ctx, openJob, plan, 1))
	claim, err := g.Claim(ctx, openJob, "aggregation-partial", time.Minute)
	must(t, err)
	must(t, g.Generate(ctx, claim))
	one, _, err := outbox.New(db).ClaimBatch(ctx, "aggregation-partial", 1, time.Minute)
	must(t, err)
	if len(one) != 1 {
		t.Fatal(len(one))
	}
	final, err := prepareReport(ctx, c, id, one[0], 5)
	must(t, err)
	_, err = c.ReportExecution(ctx, final)
	must(t, err)
	partial, err := q.Progress(ctx, openJob)
	must(t, err)
	if partial.Planned != 2 || partial.Generated != 1 || partial.SettledResults != 1 || partial.GenerationComplete || partial.PlanningClosed || partial.ExecutionSettled {
		t.Fatal(partial)
	}
	evidence(t, dir, "partial-generation", partial)
	// 未授权前置处置由夹具构造，本阶段未实现 T9/T11 清扫。
	disposedJob := planCommands(t, ctx, db, req.ExecutorId, "disposed-without-launch", 2)
	_, err = db.ExecContext(ctx, `UPDATE execution_attempts a JOIN execution_units u ON u.current_attempt_id=a.id
	SET a.status='REVOKED',u.status='SKIPPED' WHERE u.job_id=? AND u.plan_key=0`, disposedJob)
	must(t, err)
	_, err = db.ExecContext(ctx, "UPDATE execution_units SET status='SKIPPED' WHERE job_id=? AND plan_key=1", disposedJob)
	must(t, err)
	disposed, err := q.Progress(ctx, disposedJob)
	must(t, err)
	if disposed.NotRun != 1 || disposed.SafetyPending != 1 || disposed.Unresolved != 1 || disposed.ExecutionSettled {
		t.Fatal(disposed)
	}
	evidence(t, dir, "disposal-gate", disposed)
	if os.Getenv("TASKMESH_WP3_LINUX") == "1" {
		socket, err := net.Listen("tcp", "127.0.0.1:0")
		must(t, err)
		address := socket.Addr().String()
		must(t, socket.Close())
		token := fmt.Sprintf("%064x", time.Now().UnixNano())
		api := spawn(t, ctx, dir, "aggregation-api", "api", "TASKMESH_HTTP_ADDR="+address, "TASKMESH_JOB_READ_TOKEN="+token)
		api.ready(t, ctx, `"msg":"service_started"`)
		call := func(path string, auth bool, status int, out any) {
			t.Helper()
			req, err := http.NewRequestWithContext(ctx, "GET", "http://"+address+path, nil)
			must(t, err)
			if auth {
				req.Header.Set("Authorization", "Bearer "+token)
			}
			res, err := http.DefaultClient.Do(req)
			must(t, err)
			defer res.Body.Close()
			if res.StatusCode != status {
				t.Fatal(path, res.StatusCode, status)
			}
			if out != nil {
				must(t, json.NewDecoder(res.Body).Decode(out))
			}
		}
		path := fmt.Sprintf("/v1/jobs/%d", job)
		call(path+"/progress", false, http.StatusUnauthorized, nil)
		var public aggregation.Progress
		call(path+"/progress", true, http.StatusOK, &public)
		if !reflect.DeepEqual(public, observed) {
			t.Fatal(public, observed)
		}
		var units, results aggregation.Page
		call(path+"/units?limit=1", true, http.StatusOK, &units)
		call(path+"/results?limit=3", true, http.StatusOK, &results)
		if len(units.Items) != 1 || units.NextAfter == nil || *units.NextAfter != 0 || len(results.Items) != 2 || !results.Items[0].SafetyPending {
			t.Fatal(units, results)
		}
		evidence(t, dir, "aggregation-http", map[string]any{"unauthorized": 401, "authorized": 200, "current": public, "cursor_zero_retained": true, "result_items": len(results.Items)})
	}
	evidence(t, dir, "aggregation-correctness", map[string]any{"before": p, "after": observed, "historical": h, "independent": independent})
}
