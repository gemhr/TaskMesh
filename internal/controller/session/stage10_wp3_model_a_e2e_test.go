package session

import (
	"context"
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

	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
)

func TestStage10ModelACapacity(t *testing.T) {
	_, db, dir := real(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	_, port, err := net.SplitHostPort(os.Getenv("TASKMESH_GRPC_ADDR"))
	must(t, err)
	server := spawn(t, ctx, dir, "wp3-model-a-controller", "controller", "TASKMESH_GRPC_ADDR=0.0.0.0:"+port)
	server.ready(t, ctx, `"msg":"service_started"`)
	conn, err := broker.Dial(ctx, 4*time.Second)
	must(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	must(t, err)
	defer ch.Close()
	const id, n = "stage10-model-a", 240
	queue, err := broker.Declare(ch, id)
	must(t, err)
	p := generation.Plan{ExecutorID: id, Items: make([]string, n)}
	assets := map[int]map[string]any{}
	for i := range n {
		p.Items[i] = fmt.Sprint(i + 1)
		assets[i] = map[string]any{"Executable": "model-a.sh", "TimeoutSeconds": 15}
	}
	raw, err := json.Marshal(p)
	must(t, err)
	evidence(t, dir, "model-a-assets", map[string]any{fmt.Sprintf("%x", sha256.Sum256(raw)): assets})
	must(t, os.WriteFile(filepath.Join(dir, "model-a.sh"), []byte("#!/bin/sh\nset -eu\nprintf '%s\\n' \"$TASKMESH_LAUNCH_ID\" > effect\n"), 0600))
	prefix := strings.TrimSuffix(os.Getenv("TASKMESH_SESSION_BROKER"), "-rabbitmq-1")
	node := prefix + "-model-a"
	docker := func(args ...string) []byte {
		t.Helper()
		raw, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %s: %v %s", args[0], err, raw)
		}
		return raw
	}
	docker("run", "-d", "--init", "--name", node, "--network", prefix+"_default", "--mount", "type=bind,src="+dir+",dst=/evidence",
		"-e", "TASKMESH_CONTROLLER_TARGET=host.docker.internal:"+port, "-e", "TASKMESH_AMQP_ADDR=rabbitmq:5672",
		"-e", "TASKMESH_AMQP_USER="+os.Getenv("TASKMESH_AMQP_USER"), "-e", "TASKMESH_AMQP_PASSWORD="+os.Getenv("TASKMESH_AMQP_PASSWORD"),
		"-e", "TASKMESH_EXECUTOR_ID="+id, "-e", "TASKMESH_JOURNAL_PATH=/evidence/model-a.sqlite",
		"-e", "TASKMESH_EXECUTION_ROOT=/evidence/work", "-e", "TASKMESH_EXECUTION_ASSETS=/tmp/model-a-assets.json", "-e", "TASKMESH_EXECUTION_SLOTS=6",
		"python:3.12.6-slim", "/bin/sh", "-ec",
		"cp /evidence/executor-linux /tmp/executor; cp /evidence/model-a-assets.json /evidence/model-a.sh /tmp/; chmod +x /tmp/executor /tmp/model-a.sh; /tmp/executor || :; exec sleep infinity")
	t.Cleanup(func() {
		raw, _ := exec.Command("docker", "logs", node).CombinedOutput()
		_ = os.WriteFile(filepath.Join(dir, "model-a-executor.log"), raw, 0600)
		_ = exec.Command("docker", "rm", "-f", node).Run()
	})
	wait(t, ctx, 15*time.Second, func() bool {
		var registered int
		return db.QueryRowContext(ctx, "SELECT COUNT(*) FROM executor_nodes WHERE id=?", id).Scan(&registered) == nil && registered == 1
	})
	start := time.Now()
	job := planCommands(t, ctx, db, id, "wp3-representative-model-a", n)
	generated := time.Since(start)
	pool, err := broker.NewPublishPool(ctx, broker.PoolConfig{Connections: 1, Channels: 1, Window: 32, GlobalWindow: 32, ConfirmTimeout: 5 * time.Second, IOTimeout: 5 * time.Second})
	must(t, err)
	defer pool.Close(ctx)
	cfg := outbox.DefaultDispatchConfig("wp3-model-a")
	cfg.StopWhenIdle = true
	d, err := outbox.NewDispatcher(outbox.New(db), pool, cfg)
	must(t, err)
	stats, err := d.Run(ctx)
	must(t, err)
	if stats.Published != n {
		t.Fatal(stats)
	}
	pub := time.Since(start) - generated
	progress := aggregation.New(db)
	wait(t, ctx, 150*time.Second, func() bool {
		p, err := progress.Progress(ctx, job)
		return err == nil && p.Status == "COMPLETED" && p.SettledResults == n && p.Success == n
	})
	var count, unique, safe int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*),COUNT(DISTINCT r.launch_id),SUM(e.decision='SAFE')
 FROM execution_reports r JOIN execution_safety_evidence e USING(attempt_id)
 JOIN execution_attempts a ON a.id=r.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?`, job).Scan(&count, &unique, &safe))
	local := strings.TrimSpace(string(docker("exec", node, "python", "-c", "import json,sqlite3; db=sqlite3.connect('/evidence/model-a.sqlite'); print(json.dumps([db.execute(q).fetchone()[0] for q in [\"select count(*) from journal_receipts where state='DONE'\",\"select count(*) from journal_reporting where acknowledged_us is not null\",\"select count(*) from journal_safety_reporting where acknowledged_us is not null\"]]))")))
	var counts []int
	must(t, json.Unmarshal([]byte(local), &counts))
	effects, err := filepath.Glob(filepath.Join(dir, "work", "*", "*", "effect"))
	must(t, err)
	q, err := ch.QueueInspect(queue)
	must(t, err)
	if count != n || unique != n || safe != n || len(effects) != n || q.Messages != 0 {
		t.Fatal(count, unique, safe, len(effects), q.Messages)
	}
	// 中心 COMMIT 可能早于本地回执持久化，允许对应回执排空。
	wait(t, ctx, 8*time.Second, func() bool {
		if len(counts) == 3 && counts[0] == n && counts[1] == n && counts[2] == n {
			return true
		}
		local := docker("exec", node, "python", "-c", "import json,sqlite3; db=sqlite3.connect('/evidence/model-a.sqlite'); print(json.dumps([db.execute(q).fetchone()[0] for q in [\"select count(*) from journal_receipts where state='DONE'\",\"select count(*) from journal_reporting where acknowledged_us is not null\",\"select count(*) from journal_safety_reporting where acknowledged_us is not null\"]]))")
		must(t, json.Unmarshal(local, &counts))
		return false
	})
	evidence(t, dir, "model-a-capacity", map[string]any{"count": count, "unique_launches": unique, "safe": safe, "local_done_t8_t10": counts,
		"effects": len(effects), "queue_ready": q.Messages, "job": job, "generation_s": generated.Seconds(),
		"publisher_s": pub.Seconds(), "elapsed_s": time.Since(start).Seconds(), "real_linux": true})
}
