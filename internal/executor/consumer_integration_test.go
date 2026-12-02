package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
)

func TestConsumerStage4Link(t *testing.T) {
	container := os.Getenv("TASKMESH_CONSUMER_BROKER")
	dir := os.Getenv("TASKMESH_CONSUMER_EVIDENCE")
	if !strings.HasPrefix(container, "tm-stage5-wp2-") || dir == "" {
		t.Skip("需要隔离联动基础设施")
	}
	ctx, stop := context.WithTimeout(context.Background(), 45*time.Second)
	defer stop()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := mysql.FromEnv()
	must(err)
	cfg.InterpolateParams = true
	db, err := mysql.Open(ctx, cfg)
	must(err)
	defer db.Close()
	connection, err := broker.Dial(ctx, 3*time.Second)
	must(err)
	defer connection.CloseDeadline(time.Now().Add(time.Second))
	ch, err := connection.Channel()
	must(err)
	id := "wp2-stage4-link"
	queue, err := broker.Declare(ch, id)
	must(err)
	_, err = db.ExecContext(ctx, "INSERT INTO executor_nodes VALUES (?,1,UTC_TIMESTAMP(6)+INTERVAL 1 HOUR,'INDEPENDENT')", id)
	must(err)
	r, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, id+".sqlite"), ExecutorID: id})
	must(err)
	defer r.Close()
	p, err := broker.NewPublishPool(ctx, broker.PoolConfig{Connections: 1, Channels: 1, Window: 256, GlobalWindow: 256, ConfirmTimeout: 5 * time.Second, IOTimeout: 3 * time.Second})
	must(err)
	defer p.Close(ctx)
	consumer, err := broker.NewConsumer(r, broker.ConsumerSession{ExecutorID: id, VolumeID: r.VolumeID(), Epoch: 1}, broker.DefaultConsumerConfig())
	must(err)
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- consumer.Run(run) }()
	const n = 1000
	service := generation.New(db)
	plan := generation.Plan{ExecutorID: id, Items: make([]string, n)}
	for i := range n {
		plan.Items[i] = fmt.Sprintf("stage4-link-%d", i)
	}
	start := time.Now()
	job, err := service.Accept(ctx, "stage5-link", "test", plan)
	must(err)
	must(service.Initialize(ctx, job, plan, 500))
	_, err = service.GenerateJob(ctx, db, job, generation.PipelineOptions{Workers: 2, QueueCapacity: 2, Lease: time.Minute})
	must(err)
	dc := outbox.DefaultDispatchConfig("stage5-link")
	dc.StopWhenIdle = true
	d, err := outbox.NewDispatcher(outbox.New(db), p, dc)
	must(err)
	stats, err := d.Run(ctx)
	must(err)
	for consumer.Status().AckCalls < n {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	elapsed := time.Since(start)
	cancel()
	must(<-done)
	st := consumer.Status()
	if stats.Published != n || stats.Routed != n || st.Stored != n || st.AckCalls != n || st.Duplicates != 0 {
		t.Fatal(stats, st)
	}
	rows, err := db.QueryContext(ctx, `SELECT u.id,u.plan_key,a.id,a.executor_id,a.executor_session_epoch,m.digest,o.message_id,o.envelope
 FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id AND a.execution_unit_id=u.id
 JOIN manifests m ON m.job_id=u.job_id JOIN outbox_events o ON o.attempt_id=a.id AND o.status='PUBLISHED' WHERE u.job_id=?`, job)
	must(err)
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var unit, attempt, epoch int64
		var key int
		var target, digest, message string
		var raw []byte
		must(rows.Scan(&unit, &key, &attempt, &target, &epoch, &digest, &message, &raw))
		rec, err := r.Lookup(ctx, message)
		must(err)
		expect := generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: message, UnitID: unit, AttemptID: attempt, ExecutorID: target, Epoch: epoch, ManifestID: job, Digest: digest, PlanKey: key}
		if seen[message] || rec.Envelope != expect || !bytes.Equal(raw, rec.Body) {
			t.Fatal(message, rec.Envelope, expect)
		}
		seen[message] = true
	}
	must(rows.Err())
	if len(seen) != n {
		t.Fatal(len(seen))
	}
	data, err := exec.CommandContext(ctx, "docker", "exec", container, "rabbitmqctl", "-q", "list_queues", "name", "messages_ready", "messages_unacknowledged", "--no-table-headers").CombinedOutput()
	must(err)
	if !strings.Contains(string(data), queue+"\t0\t0") {
		t.Fatalf("队列未排空 %s", data)
	}
	evidence, err := json.MarshalIndent(map[string]any{"job": job, "count": n, "seconds": elapsed.Seconds(), "rate": float64(n) / elapsed.Seconds(), "dispatcher": stats, "consumer": st, "audited": len(seen), "queue_ready": 0, "queue_unacked": 0}, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(dir, "stage4-link.json"), evidence, 0600))
	t.Logf("正式 T1–T6 和 SQLite/ACK 联动 %d 条，%.1f/s", n, float64(n)/elapsed.Seconds())
}
