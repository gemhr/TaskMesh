package outbox

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	amqp "github.com/rabbitmq/amqp091-go"
)

type ackFrameEvidence struct {
	Forwarded bool
	Channel   uint16
	Tag       uint64
}

func stage5AckProxy(t *testing.T, forward bool) (string, <-chan ackFrameEvidence) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	requireOK(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	remote := os.Getenv("TASKMESH_AMQP_ADDR")
	evidence := make(chan ackFrameEvidence, 1)
	go func() {
		first := true
		for {
			client, e := listener.Accept()
			if e != nil {
				return
			}
			server, e := net.DialTimeout("tcp", remote, time.Second)
			if e != nil {
				client.Close()
				continue
			}
			go func(target bool) {
				defer client.Close()
				defer server.Close()
				go func() { _, _ = io.Copy(client, server); _ = client.Close() }()
				if !target {
					_, _ = io.Copy(server, client)
					return
				}
				var protocol [8]byte
				if _, e := io.ReadFull(client, protocol[:]); e != nil {
					return
				}
				if _, e := server.Write(protocol[:]); e != nil {
					return
				}
				for {
					var h [7]byte
					if _, e := io.ReadFull(client, h[:]); e != nil {
						return
					}
					n := int(binary.BigEndian.Uint32(h[3:]))
					if n > 16<<20 {
						return
					}
					body := make([]byte, n+1)
					if _, e := io.ReadFull(client, body); e != nil {
						return
					}
					ack := h[0] == 1 && n >= 13 && binary.BigEndian.Uint16(body) == 60 && binary.BigEndian.Uint16(body[2:]) == 80
					if !ack || forward {
						if _, e := server.Write(h[:]); e != nil {
							return
						}
						if _, e := server.Write(body); e != nil {
							return
						}
					}
					if ack {
						evidence <- ackFrameEvidence{forward, binary.BigEndian.Uint16(h[1:]), binary.BigEndian.Uint64(body[4:])}
						return
					}
				}
			}(first)
			first = false
		}
	}()
	return listener.Addr().String(), evidence
}

func verifyStage5Ack(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel, forward bool) {
	name := "s5-ack-block"
	if forward {
		name = "s5-ack-forward"
	}
	expected := map[string]auditMessage{}
	job, queue := addRoute(t, ctx, db, ch, name, 1, expected)
	var id string
	for id = range expected {
	}
	item := expected[id]
	path := filepath.Join(os.Getenv("TASKMESH_DISPATCH_EVIDENCE"), name+".sqlite")
	addr, seen := stage5AckProxy(t, forward)
	next := stage5Child(t, ctx, name, item.route, path, "", 0, addr)
	p := newRealPool(t, ctx, 8)
	publishStage5Message(t, ctx, p, id, item)
	var frame ackFrameEvidence
	select {
	case frame = <-seen:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if frame.Channel == 0 || frame.Tag != 1 || frame.Forwarded != forward {
		t.Fatal(frame)
	}
	// 给恢复退避和重拨留出时间，再由 Broker 独立确认最终状态。
	select {
	case <-time.After(800 * time.Millisecond):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	facts := waitStage5Queues(t, ctx, map[string]int{queue: 0}, 0)
	requireOK(t, os.WriteFile(next.path+".stop", nil, 0600))
	next.wait(t, ctx, false)
	res := readChildResult(t, next)
	r, err := journal.OpenReceiver(ctx, journal.Config{Path: path, ExecutorID: item.route})
	requireOK(t, err)
	defer r.Close()
	receipt := journalEvidence(t, ctx, r, id, item)
	rows, err := r.Pending(ctx, 1, 0, 128)
	requireOK(t, err)
	if len(rows) != 1 || res.Volume != r.VolumeID() || res.Stats.Stored != 1 || res.Stats.ConnectionGeneration != 2 ||
		!forward && (res.Stats.Redelivered != 1 || res.Stats.Duplicates != 1 || res.Stats.Delivered != 2) {
		t.Fatal(rows, res)
	}
	stopStage5Fixture(t, ctx, db, job)
	writeWP3(t, name, map[string]any{"frame": frame, "consumer": res, "broker": facts, "receipt": receipt, "unique_receipts": len(rows)})
	t.Logf("真实 AMQP ACK 转发 %t，连接代次 %d，重新交付 %d", forward, res.Stats.ConnectionGeneration, res.Stats.Redelivered)
}

func deliveryCount(d amqp.Delivery) int64 {
	switch n := d.Headers["x-delivery-count"].(type) {
	case int64:
		return n
	case int32:
		return int64(n)
	case int:
		return int64(n)
	}
	return 0
}

func verifyStage5Limit(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel) {
	expected := map[string]auditMessage{}
	job, queue := addRoute(t, ctx, db, ch, "s5-limit", 1, expected)
	var id string
	for id = range expected {
	}
	item := expected[id]
	p := newRealPool(t, ctx, 8)
	publishStage5Message(t, ctx, p, id, item)
	conn, err := broker.Dial(ctx, 3*time.Second)
	requireOK(t, err)
	defer conn.CloseDeadline(time.Now().Add(time.Second))
	const tag = "stage5-limit-control"
	get := func(in <-chan amqp.Delivery) amqp.Delivery {
		t.Helper()
		select {
		case got, ok := <-in:
			if !ok || got.MessageId != id || string(got.Body) != string(item.body) {
				t.Fatal(got.MessageId, ok)
			}
			return got
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return amqp.Delivery{}
	}
	nextChannel := func() (*amqp.Channel, <-chan amqp.Delivery) {
		a, err := conn.Channel()
		requireOK(t, err)
		requireOK(t, a.Qos(1, 0, false))
		in, err := a.Consume(queue, tag, false, false, false, false, nil)
		requireOK(t, err)
		return a, in
	}
	a, in := nextChannel()
	first := get(in)
	requireOK(t, a.Nack(first.DeliveryTag, false, true))
	second := get(in)
	if deliveryCount(first) != deliveryCount(second) {
		t.Fatal(first.Headers, second.Headers)
	}
	requireOK(t, a.Close())
	var observed []int64
	for i := int64(1); i <= 10; i++ {
		a, in = nextChannel()
		d := get(in)
		n := deliveryCount(d)
		if n != i {
			t.Fatalf("关闭后的失败代次 %d，预期 %d，headers=%v", n, i, d.Headers)
		}
		observed = append(observed, n)
		if i == 10 {
			requireOK(t, a.Cancel(tag, false))
			requireOK(t, a.Nack(d.DeliveryTag, false, true))
		}
		requireOK(t, a.Close())
	}
	path := filepath.Join(os.Getenv("TASKMESH_DISPATCH_EVIDENCE"), "limit.sqlite")
	next := stage5Child(t, ctx, "s5-limit-child", item.route, path, "", 0, "")
	next.wait(t, ctx, false)
	result := readChildResult(t, next)
	if result.Pause == nil || result.Pause.Reason != "delivery_count_guard" || result.Stats.AckCalls != 0 || result.Stats.Requeued != 1 ||
		result.Stats.ConnectionGeneration != 1 || result.Stats.ChannelGeneration != 1 {
		t.Fatal(result)
	}
	a, in = nextChannel()
	after := get(in)
	if deliveryCount(after) != 10 {
		t.Fatal(after.Headers)
	}
	requireOK(t, a.Cancel(tag, false))
	requireOK(t, a.Nack(after.DeliveryTag, false, true))
	requireOK(t, a.Close())
	facts := waitStage5Queues(t, ctx, map[string]int{queue: 1}, 0)
	stopStage5Fixture(t, ctx, db, job)
	writeWP3(t, "s5-delivery-limit", map[string]any{"nack_before": deliveryCount(first), "nack_after": deliveryCount(second), "close_counts": observed, "after_pause": deliveryCount(after), "consumer": result, "broker": facts, "id": id})
	t.Log("真实 quorum Nack 计数不增；主动关闭逐次增加；应用在 10 停止并保留消息")
}

func verifyStage5Outage(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel) {
	expected := map[string]auditMessage{}
	job, queue := addRoute(t, ctx, db, ch, "s5-outage", 1, expected)
	var id string
	for id = range expected {
	}
	item := expected[id]
	p := newRealPool(t, ctx, 8)
	publishStage5Message(t, ctx, p, id, item)
	container := os.Getenv("TASKMESH_DISPATCH_BROKER")
	docker := func(action string) error {
		raw, err := exec.CommandContext(ctx, "docker", action, container).CombinedOutput()
		if err != nil {
			return fmt.Errorf("%s %s: %w", action, raw, err)
		}
		return nil
	}
	requireOK(t, docker("stop"))
	defer func() { _ = docker("start") }()
	path := filepath.Join(os.Getenv("TASKMESH_DISPATCH_EVIDENCE"), "outage.sqlite")
	started := time.Now()
	next := stage5Child(t, ctx, "s5-outage-child", item.route, path, "", 1, "")
	select {
	case <-time.After(1200 * time.Millisecond):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := os.Stat(next.path + ".ready"); !os.IsNotExist(err) {
		t.Fatal("Broker 停机期间不应 Ready", err)
	}
	requireOK(t, docker("start"))
	next.wait(t, ctx, false)
	proof := readChildResult(t, next)
	if proof.Stats.Stored != 1 || proof.Stats.AckCalls != 1 {
		t.Fatal(proof)
	}
	facts := waitStage5Queues(t, ctx, map[string]int{queue: 0}, 0)
	r, err := journal.OpenReceiver(ctx, journal.Config{Path: path, ExecutorID: item.route})
	requireOK(t, err)
	defer r.Close()
	receipt := journalEvidence(t, ctx, r, id, item)
	stopStage5Fixture(t, ctx, db, job)
	writeWP3(t, "s5-outage", map[string]any{"broker": facts, "consumer": proof, "receipt": receipt, "wall_seconds": time.Since(started).Seconds()})
}
