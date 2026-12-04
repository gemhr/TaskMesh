package session

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
)

func TestControlledResourceLinux(t *testing.T) {
	if os.Getenv("TASKMESH_WP2_LINUX") != "1" {
		t.Skip("isolated Linux fixture required")
	}
	ctx, db, dir := real(t)
	job, plan := controlledPlan(t, ctx, db, "linux-controlled", 1, 1)
	orphanJob, orphanPlan := controlledPlan(t, ctx, db, "linux-orphan", 1, 1)
	env := envID(t, ctx, db, job)
	orphanEnv := envID(t, ctx, db, orphanJob)
	assets := map[string]map[int]map[string]any{}
	for i, p := range []any{plan, orphanPlan} {
		body, e := json.Marshal(p)
		must(t, e)
		hash := fmt.Sprintf("%x", sha256.Sum256(body))
		assets[hash] = map[int]map[string]any{0: {"Executable": "controlled.sh", "Args": []string{[]string{"5", "90"}[i]}, "TimeoutSeconds": 100}}
	}
	evidence(t, dir, "controlled-assets", assets)
	must(t, os.WriteFile(filepath.Join(dir, "controlled.sh"), []byte("#!/bin/sh\nset -eu\necho \"$TASKMESH_LAUNCH_ID\" > effect.txt\necho $$ > os.pid\nsleep \"$1\"\n"), 0600))
	_, port, err := net.SplitHostPort(os.Getenv("TASKMESH_GRPC_ADDR"))
	must(t, err)
	start := func(label string) *process {
		p := spawn(t, ctx, dir, label, "controller", "TASKMESH_GRPC_ADDR=0.0.0.0:"+port)
		p.ready(t, ctx, `"msg":"service_started"`)
		return p
	}
	first := start("controlled-before-restart")
	conn, err := broker.Dial(ctx, 4*time.Second)
	must(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	must(t, err)
	defer ch.Close()
	id := "wp2-resource-linux"
	queue, err := broker.Declare(ch, id)
	must(t, err)
	prefix := strings.TrimSuffix(os.Getenv("TASKMESH_SESSION_BROKER"), "-rabbitmq-1")
	name := prefix + "-linux"
	docker := func(args ...string) []byte {
		t.Helper()
		b, e := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if e != nil {
			t.Fatalf("docker %s: %v %s", args[0], e, b)
		}
		return b
	}
	docker("run", "-d", "--init", "--name", name, "--network", prefix+"_default", "--mount", "type=bind,src="+dir+",dst=/evidence",
		"-e", "TASKMESH_CONTROLLER_TARGET=host.docker.internal:"+port, "-e", "TASKMESH_AMQP_ADDR=rabbitmq:5672",
		"-e", "TASKMESH_AMQP_USER="+os.Getenv("TASKMESH_AMQP_USER"), "-e", "TASKMESH_AMQP_PASSWORD="+os.Getenv("TASKMESH_AMQP_PASSWORD"),
		"-e", "TASKMESH_EXECUTOR_ID="+id, "-e", "TASKMESH_JOURNAL_PATH=/evidence/"+id+".sqlite",
		"-e", "TASKMESH_EXECUTION_ROOT=/evidence/work", "-e", "TASKMESH_EXECUTION_ASSETS=/tmp/controlled-assets.json", "-e", "TASKMESH_EXECUTION_SLOTS=1",
		"python:3.12.6-slim", "/bin/sh", "-ec",
		"cp /evidence/executor-linux /tmp/executor; cp /evidence/controlled-assets.json /evidence/controlled.sh /tmp/; chmod +x /tmp/executor /tmp/controlled.sh; /tmp/executor & echo $! > /evidence/executor.pid; wait $! || :; exec sleep infinity")
	t.Cleanup(func() {
		b, _ := exec.Command("docker", "logs", name).CombinedOutput()
		_ = os.WriteFile(filepath.Join(dir, "executor.log"), b, 0600)
		_ = exec.Command("docker", "rm", "-f", name).Run()
	})
	wait(t, ctx, 12*time.Second, func() bool {
		var n int
		must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM executor_nodes WHERE id=?", id).Scan(&n))
		return n == 1
	})
	catalog := scheduler.New(db)
	add := func(key string) int64 {
		rid, e := catalog.RegisterResource(ctx, key, controlledResource, key, id)
		must(t, e)
		must(t, catalog.SetHealth(ctx, rid, "HEALTHY"))
		return rid
	}
	dbConfig, err := mysql.FromEnv()
	must(t, err)
	dbConfig.User, dbConfig.Password = "root", os.Getenv("TASKMESH_MYSQL_ROOT_PASSWORD")
	root, err := mysql.Open(ctx, dbConfig)
	must(t, err)
	defer root.Close()
	barrier, err := root.Conn(ctx)
	must(t, err)
	defer barrier.Close()
	var gate int
	must(t, barrier.QueryRowContext(ctx, "SELECT GET_LOCK('wp2_resource_cleanup',0)").Scan(&gate))
	if gate != 1 {
		t.Fatal(gate)
	}
	_, err = root.ExecContext(ctx, `CREATE TRIGGER wp2_resource_cleanup BEFORE INSERT ON resource_safety_settlements FOR EACH ROW
 DO GET_LOCK('wp2_resource_cleanup',10)`)
	must(t, err)
	rid := add("linux-controlled")
	waitOperation := func(owner int64) (string, string) {
		var launch, volume string
		wait(t, ctx, 15*time.Second, func() bool {
			var n int
			must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM controlled_resource_operations op JOIN execution_attempts a ON a.id=op.attempt_id
 JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.environment_run_id=? AND op.cleaned_at IS NULL`, owner).Scan(&n))
			return n == 1
		})
		must(t, db.QueryRowContext(ctx, `SELECT op.launch_id,b.volume_id FROM controlled_resource_operations op
 JOIN execution_attempts a ON a.id=op.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id JOIN executor_bindings b ON b.executor_id=a.executor_id
 WHERE u.environment_run_id=?`, owner).Scan(&launch, &volume))
		work := filepath.Join(dir, "work", volume, launch)
		wait(t, ctx, 5*time.Second, func() bool { _, e := os.Stat(filepath.Join(work, "os.pid")); return e == nil })
		return launch, work
	}
	launched, work := waitOperation(env)
	first.kill(t)
	second := start("controlled-cleanup-window")
	wait(t, ctx, 14*time.Second, func() bool {
		var waiting int
		must(t, root.QueryRowContext(ctx, `SELECT COUNT(*) FROM performance_schema.metadata_locks WHERE OBJECT_NAME='wp2_resource_cleanup' AND LOCK_STATUS='PENDING'`).Scan(&waiting))
		return waiting > 0
	})
	second.kill(t)
	var rollbackWindow bool
	must(t, db.QueryRowContext(ctx, `SELECT o.cleaned_at IS NULL AND r.environment_run_id=? AND p.attempt_id IS NULL
 FROM environment_resources r JOIN execution_attempts a ON a.resource_id=r.id JOIN controlled_resource_operations o ON o.attempt_id=a.id
 LEFT JOIN resource_safety_settlements p ON p.attempt_id=a.id WHERE r.id=?`, env, rid).Scan(&rollbackWindow))
	if !rollbackWindow {
		t.Fatal("partial cleanup became visible")
	}
	must(t, barrier.QueryRowContext(ctx, "SELECT RELEASE_LOCK('wp2_resource_cleanup')").Scan(&gate))
	_, err = root.ExecContext(ctx, "DROP TRIGGER wp2_resource_cleanup")
	must(t, err)
	start("controlled-resumed")
	wait(t, ctx, 18*time.Second, func() bool {
		var n int
		must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM environment_resources WHERE id=? AND state='AVAILABLE' AND environment_run_id IS NULL", rid).Scan(&n))
		return n == 1
	})
	effect, err := os.ReadFile(filepath.Join(work, "effect.txt"))
	must(t, err)
	if strings.TrimSpace(string(effect)) != launched {
		t.Fatal(string(effect))
	}
	var reports, linux, proof, grants int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(r.attempt_id),COUNT(e.attempt_id),COUNT(p.attempt_id),COUNT(g.attempt_id)
 FROM execution_attempts a LEFT JOIN execution_reports r ON r.attempt_id=a.id LEFT JOIN execution_safety_evidence e ON e.attempt_id=a.id
 LEFT JOIN resource_safety_settlements p ON p.attempt_id=a.id LEFT JOIN execution_start_grants g ON g.attempt_id=a.id WHERE a.resource_id=?`, rid).Scan(&reports, &linux, &proof, &grants))
	if reports != 1 || linux != 1 || proof != 1 || grants != 1 {
		t.Fatal(reports, linux, proof, grants)
	}
	orphan := add("linux-orphan")
	oldLaunch, oldWork := waitOperation(orphanEnv)
	pid, err := os.ReadFile(filepath.Join(oldWork, "os.pid"))
	must(t, err)
	docker("exec", name, "sh", "-ec", "kill -KILL $(cat /evidence/executor.pid)")
	wait(t, ctx, 20*time.Second, func() bool {
		var expired bool
		must(t, db.QueryRowContext(ctx, "SELECT lease_until<=UTC_TIMESTAMP(6) FROM executor_nodes WHERE id=?", id).Scan(&expired))
		return expired
	})
	docker("exec", name, "sh", "-ec", `kill -0 "$1"`, "probe", strings.TrimSpace(string(pid)))
	var frozen, closed int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*),COUNT(o.cleaned_at) FROM environment_resources r JOIN execution_attempts a ON a.resource_id=r.id
 JOIN controlled_resource_operations o ON o.attempt_id=a.id WHERE r.id=? AND r.environment_run_id=? AND r.state='OCCUPIED'`, orphan, orphanEnv).Scan(&frozen, &closed))
	if frozen != 1 || closed != 0 {
		t.Fatal(frozen, closed)
	}
	q, err := ch.QueueInspect(queue)
	must(t, err)
	if q.Messages != 0 {
		t.Fatal(q.Messages)
	}
	evidence(t, dir, "controlled-linux", map[string]any{"real_start": launched, "device_operations": 2, "settled_operation": 1,
		"controller_restart": true, "killed_during_cleanup_rolled_back": rollbackWindow, "executor_expired_orphan": oldLaunch, "orphan_process_alive": true, "orphan_resource_frozen": true, "broker_ready": q.Messages})
}
