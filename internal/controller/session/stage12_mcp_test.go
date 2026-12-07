package session

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/mcpserver"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
)

func TestStage12MCP(t *testing.T) {
	ctx, db, dir := real(t)
	api := spawn(t, ctx, dir, "actual-api", "api")
	api.ready(t, ctx, `"msg":"service_started"`)
	endpoint := "http://" + os.Getenv("TASKMESH_HTTP_ADDR")
	u, err := url.Parse(endpoint)
	must(t, err)
	var lose atomic.Bool
	lose.Store(true)
	reverse := httputil.NewSingleHostReverseProxy(u)
	reverse.ModifyResponse = func(res *http.Response) error {
		if res.Request.URL.Path == "/v1/shared-jobs" && res.StatusCode == 202 && lose.CompareAndSwap(true, false) {
			_, err := io.Copy(io.Discard, res.Body)
			if err != nil {
				return err
			}
			return fmt.Errorf("isolated post-commit response loss")
		}
		return nil
	}
	proxy := httptest.NewServer(reverse)
	defer proxy.Close()
	auth := rand.Text() + rand.Text()
	clientAuth := rand.Text() + rand.Text()
	otherAuth := rand.Text() + rand.Text()
	grants := []mcpserver.Grant{{Subject: "wp1-fixture", Token: auth, Resources: []int64{1}, Submit: true, Stop: true, Expires: time.Now().Add(time.Hour)}, {Subject: "other-fixture", Token: otherAuth, Expires: time.Now().Add(time.Hour)}}
	raw, err := json.Marshal(grants)
	must(t, err)
	f, err := os.CreateTemp(filepath.Dir(dir), "mcp-credentials-*")
	must(t, err)
	defer os.Remove(f.Name())
	_, err = f.Write(raw)
	must(t, err)
	must(t, f.Close())
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	addr := l.Addr().String()
	must(t, l.Close())
	start := func(up string) *process {
		p := spawn(t, ctx, dir, "mcp-"+fmt.Sprint(time.Now().UnixNano()), "mcp", "TASKMESH_MCP_ADDR="+addr, "TASKMESH_MCP_HOST="+addr,
			"TASKMESH_MCP_CLIENT_TOKEN="+clientAuth, "TASKMESH_MCP_API="+up, "TASKMESH_MCP_GRANTS_FILE="+f.Name(), "TASKMESH_METRICS_ADDR=")
		wait(t, ctx, 5*time.Second, func() bool {
			res, err := http.Get("http://" + addr + "/healthz")
			if err != nil {
				return false
			}
			res.Body.Close()
			return res.StatusCode == 200
		})
		return p
	}
	m := start(proxy.URL)
	run := func(phase string, job int64, extra ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "python", "scripts/stage12-mcp-client.py", phase)
		modules, err := filepath.Abs(".ai/tmp/stage12-mcp-python")
		must(t, err)
		cmd.Env = append(os.Environ(), "PYTHONPATH="+modules, "WP1_CLIENT="+clientAuth, "WP1_MCP_TOKEN="+auth, "WP1_MCP_URL=http://"+addr+"/mcp", fmt.Sprintf("WP1_MCP_JOB=%d", job))
		cmd.Env = append(cmd.Env, extra...)
		out, err := cmd.CombinedOutput()
		must(t, os.WriteFile(filepath.Join(dir, "python-"+phase+".log"), out, 0600))
		if err != nil {
			t.Fatalf("independent client: %v %s", err, out)
		}
	}
	run("lost", 0)
	var job int64
	var count int
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*),MIN(id) FROM jobs").Scan(&count, &job))
	if count != 1 || lose.Load() {
		t.Fatal("expected one committed job", count)
	}
	m.kill(t)
	m = start(endpoint)
	run("recover", job)
	run("isolation", job, "WP1_OTHER_TOKEN="+otherAuth)
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM jobs").Scan(&count))
	if count != 1 {
		t.Fatal(count)
	}
	var stopped bool
	must(t, db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM job_stops WHERE job_id=?)", job).Scan(&stopped))
	if !stopped {
		t.Fatal("T9 missing")
	}
	run("execute-submit", 0)
	m.kill(t)
	var executeJob int64
	var digest string
	must(t, db.QueryRowContext(ctx, "SELECT job_id,digest FROM manifests WHERE job_id<>? ORDER BY job_id DESC LIMIT 1", job).Scan(&executeJob, &digest))
	assets := map[string]any{digest: map[string]any{"0": map[string]any{"Executable": "mcp-smoke.sh", "TimeoutSeconds": 20}}}
	evidence(t, dir, "mcp-assets", assets)
	must(t, os.WriteFile(filepath.Join(dir, "mcp-smoke.sh"), []byte("#!/bin/sh\nprintf '[\"PASS\"]' > case-results.json\nprintf '%s' \"$TASKMESH_LAUNCH_ID\" > executed.txt\n"), 0600))
	_, port, err := net.SplitHostPort(os.Getenv("TASKMESH_GRPC_ADDR"))
	must(t, err)
	ctrl := spawn(t, ctx, dir, "actual-dispatch-controller", "controller", "TASKMESH_GRPC_ADDR=0.0.0.0:"+port)
	ctrl.ready(t, ctx, `"msg":"service_started"`)
	conn, err := broker.Dial(ctx, 3*time.Second)
	must(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	must(t, err)
	_, err = broker.Declare(ch, "mcp-wp1-executor")
	must(t, err)
	must(t, ch.Close())
	prefix := strings.TrimSuffix(os.Getenv("TASKMESH_SESSION_BROKER"), "-rabbitmq-1")
	name := prefix + "-mcp-linux"
	docker := exec.CommandContext(ctx, "docker", "run", "-d", "--init", "--name", name, "--network", prefix+"_default",
		"--mount", "type=bind,src="+dir+",dst=/evidence",
		"-e", "TASKMESH_CONTROLLER_TARGET=host.docker.internal:"+port, "-e", "TASKMESH_AMQP_ADDR=rabbitmq:5672",
		"-e", "TASKMESH_AMQP_USER", "-e", "TASKMESH_AMQP_PASSWORD", "-e", "TASKMESH_EXECUTOR_ID=mcp-wp1-executor",
		"-e", "TASKMESH_JOURNAL_PATH=/evidence/mcp-linux.sqlite", "-e", "TASKMESH_EXECUTION_ROOT=/evidence/work",
		"-e", "TASKMESH_EXECUTION_ASSETS=/tmp/mcp-assets.json", "-e", "TASKMESH_EXECUTION_SLOTS=1",
		"python:3.12.6-slim", "/bin/sh", "-ec",
		"cp /evidence/executor-linux /tmp/executor; cp /evidence/mcp-assets.json /evidence/mcp-smoke.sh /tmp/; chmod +x /tmp/executor /tmp/mcp-smoke.sh; exec /tmp/executor")
	out, err := docker.CombinedOutput()
	if err != nil {
		t.Fatalf("executor container: %v %s", err, out)
	}
	t.Cleanup(func() {
		logs, _ := exec.Command("docker", "logs", name).CombinedOutput()
		_ = os.WriteFile(filepath.Join(dir, "linux-executor.log"), logs, 0600)
		_ = exec.Command("docker", "rm", "-f", name).Run()
	})
	wait(t, ctx, 15*time.Second, func() bool {
		var n int
		return db.QueryRowContext(ctx, "SELECT COUNT(*) FROM executor_nodes WHERE id='mcp-wp1-executor'").Scan(&n) == nil && n == 1
	})
	sch := scheduler.New(db)
	resource, err := sch.RegisterResource(ctx, "mcp-fixture", "controlled-sql", "mcp-fixture", "mcp-wp1-executor")
	must(t, err)
	if resource != 1 {
		t.Fatal(resource)
	}
	must(t, sch.SetHealth(ctx, resource, "HEALTHY"))
	var b scheduler.Binding
	var launch, volume string
	wait(t, ctx, 25*time.Second, func() bool {
		return db.QueryRowContext(ctx, `SELECT u.id,a.id,g.launch_id,x.volume_id
 FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id JOIN execution_start_grants g ON g.attempt_id=a.id
 JOIN executor_bindings x ON x.executor_id=a.executor_id JOIN execution_reports t ON t.attempt_id=a.id
 JOIN resource_safety_settlements z ON z.attempt_id=a.id JOIN jobs j ON j.id=u.job_id
 WHERE u.job_id=? AND j.status='COMPLETED' AND t.conclusion='FINISHED'`, executeJob).Scan(&b.Unit, &b.Attempt, &launch, &volume) == nil
	})
	marker, err := os.ReadFile(filepath.Join(dir, "work", volume, launch, "executed.txt"))
	must(t, err)
	if string(marker) != launch {
		t.Fatal("Linux launch marker differs")
	}

	start(endpoint)
	run("execute-read", executeJob, fmt.Sprintf("WP1_UNIT=%d", b.Unit), fmt.Sprintf("WP1_ATTEMPT=%d", b.Attempt))
	evidence(t, dir, "mcp-execution", map[string]any{"job": executeJob, "unit": b.Unit, "attempt": b.Attempt, "real_linux_subprocess": true, "broker_delivery": true})
	evidence(t, dir, "mcp-commit-proof", map[string]any{"job": job, "count": count, "post_commit_loss": true, "process_restart": true, "t9": stopped})
}
