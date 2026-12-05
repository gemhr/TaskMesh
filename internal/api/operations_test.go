package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/controller/session"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"github.com/gin-gonic/gin"
)

const opsTestToken = "fixture-only-operations-test-token"

func callOps(r http.Handler, uri, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("GET", uri, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

type opsTestReader func(context.Context, opsQuery) (any, error)

func (f opsTestReader) Read(ctx context.Context, q opsQuery) (any, error) { return f(ctx, q) }

func TestOperationsAdmission(t *testing.T) {
	router := gin.New()
	started, release := make(chan struct{}, 2), make(chan struct{})
	operationsRoute(router, opsTestReader(func(ctx context.Context, q opsQuery) (any, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("缺查询截止")
		}
		started <- struct{}{}
		select {
		case <-release:
			return gin.H{"items": []int{}}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}), opsTestToken)
	path := "/v1/ops/jobs?status=ACTIVE"
	for _, bad := range []string{"", "incorrect"} {
		if w := callOps(router, path, bad); w.Code != 401 {
			t.Fatal(w.Code)
		}
	}
	for _, bad := range []string{"/v1/ops/jobs?status=arbitrary", "/v1/ops/units?id=-2", path + "&limit=101", path + "&after=-2"} {
		if w := callOps(router, bad, opsTestToken); w.Code != 400 {
			t.Fatal(bad, w.Code)
		}
	}
	results := make(chan int, 2)
	for range 2 {
		go func() { results <- callOps(router, path, opsTestToken).Code }()
	}
	<-started
	<-started
	if w := callOps(router, path, opsTestToken); w.Code != 429 {
		t.Fatal(w.Code)
	}
	close(release)
	for range 2 {
		if code := <-results; code != 200 {
			t.Fatal(code)
		}
	}
	cancelled := gin.New()
	operationsRoute(cancelled, opsTestReader(func(ctx context.Context, _ opsQuery) (any, error) {
		<-ctx.Done()
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Error(ctx.Err())
		}
		return nil, ctx.Err()
	}), opsTestToken)
	parent, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequestWithContext(parent, "GET", path, nil)
	req.Header.Set("Authorization", "Bearer "+opsTestToken)
	w := httptest.NewRecorder()
	cancelled.ServeHTTP(w, req)
	if w.Code != 503 {
		t.Fatal(w.Code)
	}
}

func TestOperationsMySQL(t *testing.T) {
	dir := os.Getenv("TASKMESH_SESSION_EVIDENCE")
	if dir == "" || os.Getenv("TASKMESH_STAGE11_WP2_OPERATIONS") != "1" {
		t.Skip("需要 WP2 隔离 MySQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cfg, err := mysql.FromEnv()
	mustOps(t, err)
	db, err := mysql.Open(ctx, cfg)
	mustOps(t, err)
	defer db.Close()
	r := &pb.RegisterExecutorRequest{ExecutorId: "wp2-ops", InstanceId: strings.Repeat("a", 32), VolumeId: strings.Repeat("b", 32), Credential: []byte(strings.Repeat("a", 32)), Capabilities: "INDEPENDENT"}
	_, err = session.New(db).RegisterExecutor(ctx, r)
	mustOps(t, err)
	plan := generation.Plan{ExecutorID: r.ExecutorId, Items: []string{"a", "b", "c"}}
	gen := generation.New(db)
	job, err := gen.Accept(ctx, "wp2-ops", "fixture", plan)
	mustOps(t, err)
	mustOps(t, gen.Initialize(ctx, job, plan, 3))
	claim, err := gen.Claim(ctx, job, "wp2-test", time.Minute)
	mustOps(t, err)
	mustOps(t, gen.Generate(ctx, claim))
	_, err = gen.CheckComplete(ctx, job)
	mustOps(t, err)
	var attempt int64
	mustOps(t, db.QueryRowContext(ctx, `SELECT current_attempt_id FROM execution_units WHERE job_id=? ORDER BY plan_key LIMIT 1`, job).Scan(&attempt))
	versionPlan := generation.Plan{Environments: []generation.EnvironmentPlan{{
		ResourceType: "controlled-sql", Capability: "wp2-ops", Source: "CI", Versions: []string{"r1", "r2"}, Cases: []string{"c1"},
	}}}
	versionJob, err := gen.Accept(ctx, "wp2-ops", "env-fixture", versionPlan)
	mustOps(t, err)
	mustOps(t, gen.Initialize(ctx, versionJob, versionPlan, 2))
	_, err = gen.GenerateJob(ctx, db, versionJob, generation.PipelineOptions{Workers: 1, QueueCapacity: 1, Lease: time.Minute})
	mustOps(t, err)
	var environment int64
	mustOps(t, db.QueryRowContext(ctx, "SELECT id FROM environment_runs WHERE job_id=?", versionJob).Scan(&environment))
	scheduling := scheduler.New(db)
	resource, err := scheduling.RegisterResource(ctx, "wp2-ops", "controlled-sql", "wp2-ops", r.ExecutorId)
	mustOps(t, err)
	mustOps(t, scheduling.SetHealth(ctx, resource, "HEALTHY"))
	_, err = scheduling.Allocate(ctx, scheduler.Candidate{Job: versionJob, Environment: environment, Resource: resource, Executor: r.ExecutorId, Epoch: 1})
	mustOps(t, err)
	router := gin.New()
	operationsRoute(router, sqlOpsReader{db}, opsTestToken)
	type walk struct {
		uri    string
		status int
		want   string
	}
	checks := []walk{
		{"/v1/ops/jobs?status=GENERATING", 200, `"job_id":1`},
		{"/v1/ops/session?id=wp2-ops", 200, `"epoch":1`},
		{"/v1/ops/units?id=1&limit=1", 200, `"next_after":0`},
		{"/v1/ops/units?id=1&limit=2&after=0", 200, `"next_after":null`},
		{"/v1/ops/units?id=1&limit=100", 200, `"items"`},
		{"/v1/ops/environments?id=1", 200, `"items":[]`},
		{fmt.Sprintf("/v1/ops/environments?id=%d", versionJob), 200, `"environment_run_id"`},
		{"/v1/ops/executor-attempts?id=wp2-ops&limit=2", 200, `"attempt_id"`},
		{"/v1/ops/outbox?id=1", 200, `"PENDING"`},
		{"/v1/ops/attempt?id=1", 200, `"result_accepted"`},
		{"/v1/ops/resource?id=9999", 404, ""},
		{fmt.Sprintf("/v1/ops/resource?id=%d", resource), 200, `"OCCUPIED"`},
		{"/v1/ops/session?id=does-not-exist", 404, ""},
	}
	if job != 1 || attempt != 1 {
		t.Fatal("需要独立数据库夹具", job, attempt)
	}
	responses := map[string]json.RawMessage{}
	for _, check := range checks {
		got := callOps(router, check.uri, opsTestToken)
		body := got.Body.String()
		if got.Code != check.status || !strings.Contains(body, check.want) {
			t.Fatal(check.uri, got.Code, body)
		}
		if strings.Contains(body, "credential") || strings.Contains(body, "instance_id") || strings.Contains(body, opsTestToken) || strings.Contains(body, string(r.Credential)) {
			t.Fatal("运维响应泄漏凭据")
		}
		if got.Code == 200 {
			responses[check.uri] = json.RawMessage(body)
		}
	}
	out, err := json.MarshalIndent(responses, "", "  ")
	mustOps(t, err)
	mustOps(t, os.WriteFile(filepath.Join(dir, "operations-responses.json"), out, 0600))
	for kind, identity := range map[string]string{"units": "1", "environments": fmt.Sprint(versionJob), "outbox": "1", "attempt": "1", "executor-attempts": "wp2-ops", "resource": fmt.Sprint(resource), "session": "wp2-ops"} {
		q, err := parseOps(kind, identity, "", "-1", "50")
		mustOps(t, err)
		var plan []byte
		err = db.QueryRowContext(ctx, "EXPLAIN FORMAT=JSON "+q.query, q.args...).Scan(&plan)
		if errors.Is(err, sql.ErrNoRows) {
			t.Fatal(kind, err)
		}
		mustOps(t, err)
		mustOps(t, os.WriteFile(filepath.Join(dir, "explain-"+kind+".json"), plan, 0600))
	}
}
func mustOps(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
