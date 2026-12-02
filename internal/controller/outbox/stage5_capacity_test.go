package outbox

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/executor"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
)

type stage5Receiver struct {
	target    string
	expected  int
	receiver  *journal.Receiver
	consumer  *broker.Consumer
	stop      context.CancelFunc
	done      chan error
	path      string
	started   time.Time
	completed time.Time
}

func startStage5Receiver(t *testing.T, ctx context.Context, target string, n int) *stage5Receiver {
	t.Helper()
	path := filepath.Join(os.Getenv("TASKMESH_DISPATCH_EVIDENCE"), target+".sqlite")
	r, err := journal.OpenReceiver(ctx, journal.Config{Path: path, ExecutorID: target})
	requireOK(t, err)
	mode, sync, err := r.Settings(ctx)
	requireOK(t, err)
	if mode != "wal" || sync != 2 {
		t.Fatal(mode, sync)
	}
	c, err := executor.NewCommandConsumer(r, broker.ConsumerSession{ExecutorID: target, VolumeID: r.VolumeID(), Epoch: 1}, broker.DefaultConsumerConfig())
	requireOK(t, err)
	run, stop := context.WithCancel(ctx)
	x := &stage5Receiver{target: target, expected: n, receiver: r, consumer: c, stop: stop, done: make(chan error, 1), path: path, started: time.Now()}
	go func() { x.done <- c.Run(run) }()
	t.Cleanup(func() { stop(); _ = r.Close() })
	waitFor(t, ctx, func() bool { return c.Status().Ready })
	return x
}

func (r *stage5Receiver) await(t *testing.T, ctx context.Context) {
	t.Helper()
	waitFor(t, ctx, func() bool {
		select {
		case err := <-r.done:
			t.Fatalf("消费提前结束 %s %v", r.target, err)
		default:
		}
		if r.consumer.Status().AckCalls >= r.expected {
			r.completed = time.Now()
			return true
		}
		return false
	})
}

func (r *stage5Receiver) drain(t *testing.T, ctx context.Context) {
	t.Helper()
	r.stop()
	select {
	case err := <-r.done:
		requireOK(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func readStage5QueueFacts(t *testing.T, ctx context.Context) string {
	t.Helper()
	container := os.Getenv("TASKMESH_DISPATCH_BROKER")
	raw, err := exec.CommandContext(ctx, "docker", "exec", container, "rabbitmqctl", "-q", "list_queues", "name", "messages_ready", "messages_unacknowledged", "arguments", "--no-table-headers").CombinedOutput()
	if err != nil {
		t.Fatalf("队列独立查询 %s: %v", raw, err)
	}
	return string(raw)
}

func waitStage5Queues(t *testing.T, ctx context.Context, queues map[string]int, wantUnacked int) map[string]string {
	t.Helper()
	local, cancel := context.WithTimeout(ctx, 18*time.Second)
	defer cancel()
	for {
		facts := map[string]string{}
		for _, line := range strings.Split(readStage5QueueFacts(t, local), "\n") {
			var queue string
			var ready, unacked int
			if _, err := fmt.Sscan(line, &queue, &ready, &unacked); err != nil {
				continue
			}
			if want, ok := queues[queue]; ok && ready == want && unacked == wantUnacked {
				facts[queue] = line
			}
		}
		if len(facts) == len(queues) {
			return facts
		}
		select {
		case <-local.Done():
			t.Fatalf("Broker 指标未收敛 %v", facts)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func auditStage5Receivers(t *testing.T, ctx context.Context, receivers map[string]*stage5Receiver, expected map[string]auditMessage, facts map[string]string) map[string]any {
	t.Helper()
	all := map[string]any{}
	volumes := map[string]bool{}
	// 正常容量每个队列最终应为 0 / 0。
	for _, r := range receivers {
		st := r.consumer.Status()
		volume := r.receiver.VolumeID()
		if st.Stored != r.expected || st.AckCalls != r.expected || st.Delivered != r.expected || st.Duplicates != 0 || st.AckErrors != 0 || st.Requeued != 0 ||
			st.ChannelGeneration != 1 || st.ConnectionGeneration != 1 || st.Ready || volumes[volume] || volume == "" {
			t.Fatalf("消费状态 %s %s %+v", r.target, volume, st)
		}
		volumes[volume] = true
		var last int64
		n := 0
		for {
			records, err := r.receiver.Pending(ctx, 1, last, 128)
			requireOK(t, err)
			if len(records) == 0 {
				break
			}
			for _, x := range records {
				id := x.Envelope.MessageID
				want, ok := expected[id]
				if !ok || want.route != r.target || !bytes.Equal(want.body, x.Body) || x.State != "STORED" {
					t.Fatal(r.target, id, ok)
				}
				delete(expected, id)
				last = x.Seq
				n++
			}
		}
		if n != r.expected {
			t.Fatal(r.target, n, r.expected)
		}
		size := func(path string) int64 {
			f, e := os.Stat(path)
			if e != nil {
				return 0
			}
			return f.Size()
		}
		all[r.target] = map[string]any{"volume_id": volume, "audit": n, "stats": st, "db_bytes": size(r.path), "wal_bytes": size(r.path + "-wal"),
			"ack_observed": r.completed.UTC(), "started": r.started.UTC(), "broker": facts["taskmesh.executor."+r.target+".commands.v1"]}
	}
	if len(expected) != 0 {
		t.Fatal("Journal 缺失", len(expected))
	}
	return all
}
