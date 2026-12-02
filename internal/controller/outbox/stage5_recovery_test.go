package outbox

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/executor"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	amqp "github.com/rabbitmq/amqp091-go"
)

type stage5GateJournal struct {
	*journal.Receiver
	before, after func(context.Context, []journal.Input) error
}

func (s stage5GateJournal) ReceiveBatch(ctx context.Context, e int64, in []journal.Input) ([]journal.Result, journal.BatchStats, error) {
	if s.before != nil {
		if err := s.before(ctx, in); err != nil {
			return nil, journal.BatchStats{}, err
		}
	}
	out, stats, err := s.Receiver.ReceiveBatch(ctx, e, in)
	if err == nil && s.after != nil {
		err = s.after(ctx, in)
		if err != nil {
			return nil, stats, err
		}
	}
	return out, stats, err
}

func TestStage5Child(t *testing.T) {
	marker := os.Getenv("TASKMESH_STAGE5_CHILD")
	if marker == "" {
		t.Skip("由 WP3 实验父进程启动")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	id := os.Getenv("TASKMESH_STAGE5_TARGET")
	path := os.Getenv("TASKMESH_STAGE5_JOURNAL")
	r, err := journal.OpenReceiver(ctx, journal.Config{Path: path, ExecutorID: id})
	requireOK(t, err)
	defer r.Close()
	write := func(suffix string, v any) {
		data, err := json.Marshal(v)
		requireOK(t, err)
		requireOK(t, os.WriteFile(marker+suffix+".tmp", data, 0600))
		requireOK(t, os.Rename(marker+suffix+".tmp", marker+suffix))
	}
	gate := func(ctx context.Context, in []journal.Input) error {
		write(".barrier", map[string]any{"pid": os.Getpid(), "volume": r.VolumeID(), "input": in})
		<-ctx.Done()
		return ctx.Err()
	}
	var store broker.ReceiptJournal = r
	switch os.Getenv("TASKMESH_STAGE5_POINT") {
	case "before":
		store = stage5GateJournal{Receiver: r, before: gate}
	case "after":
		store = stage5GateJournal{Receiver: r, after: gate}
	}
	epoch := int64(1)
	if value := os.Getenv("TASKMESH_STAGE5_TEST_EPOCH"); value != "" {
		epoch, err = strconv.ParseInt(value, 10, 64)
		requireOK(t, err)
	}
	c, err := executor.NewCommandConsumer(store, broker.ConsumerSession{ExecutorID: id, VolumeID: r.VolumeID(), Epoch: epoch}, broker.DefaultConsumerConfig())
	requireOK(t, err)
	run, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- c.Run(run) }()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	want, _ := strconv.Atoi(os.Getenv("TASKMESH_STAGE5_ACKS"))
	announced := false
	for {
		select {
		case err := <-done:
			var pause *broker.PauseError
			if !errors.As(err, &pause) {
				requireOK(t, err)
			}
			write(".result", map[string]any{"pid": os.Getpid(), "volume": r.VolumeID(), "stats": c.Status(), "pause": pause})
			return
		case <-tick.C:
			st := c.Status()
			if st.Ready && !announced {
				announced = true
				write(".ready", map[string]any{"pid": os.Getpid(), "volume": r.VolumeID()})
			}
			_, released := os.Stat(marker + ".stop")
			if released == nil || (want > 0 && st.AckCalls >= want) {
				stop()
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func stage5Child(t *testing.T, ctx context.Context, name, target, path, point string, acks int, proxy string) *recoveryProcess {
	t.Helper()
	prefix := filepath.Join(os.Getenv("TASKMESH_DISPATCH_EVIDENCE"), name)
	out, err := os.Create(prefix + ".log")
	requireOK(t, err)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStage5Child$", "-test.v")
	cmd.Env = append(os.Environ(), "TASKMESH_STAGE5_CHILD="+prefix, "TASKMESH_STAGE5_TARGET="+target, "TASKMESH_STAGE5_JOURNAL="+path, "TASKMESH_STAGE5_POINT="+point, "TASKMESH_STAGE5_ACKS="+strconv.Itoa(acks))
	if proxy != "" {
		cmd.Env = append(cmd.Env, "TASKMESH_AMQP_ADDR="+proxy)
	}
	cmd.Stdout, cmd.Stderr = out, out
	requireOK(t, cmd.Start())
	p := &recoveryProcess{cmd: cmd, path: prefix, done: make(chan struct{})}
	go func() { defer close(p.done); p.err = cmd.Wait(); _ = out.Close() }()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = cmd.Process.Kill()
			<-p.done
		}
	})
	return p
}

type childReceiptResult struct {
	PID    int
	Volume string
	Stats  broker.ConsumerStats
	Pause  *broker.PauseError
}

func readChildResult(t *testing.T, p *recoveryProcess) childReceiptResult {
	t.Helper()
	raw, err := os.ReadFile(p.path + ".result")
	requireOK(t, err)
	var x childReceiptResult
	requireOK(t, json.Unmarshal(raw, &x))
	return x
}

func publishStage5Message(t *testing.T, ctx context.Context, p *broker.PublishPool, id string, item auditMessage) {
	t.Helper()
	waitFor(t, ctx, func() bool { return p.Status().Slots[0].Ready })
	r, err := p.Submit(ctx, broker.PublishRequest{MessageID: id, RoutingKey: item.route, Exchange: broker.Exchange, Body: item.body})
	requireOK(t, err)
	select {
	case got := <-r:
		if got.Status != broker.Routed {
			t.Fatal(got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func journalEvidence(t *testing.T, ctx context.Context, r *journal.Receiver, id string, item auditMessage) journal.Receipt {
	t.Helper()
	proof, err := r.Lookup(ctx, id)
	requireOK(t, err)
	if !bytes.Equal(proof.Body, item.body) || proof.Envelope.MessageID != id || proof.Envelope.ExecutorID != item.route || proof.State != "STORED" {
		t.Fatal(proof)
	}
	return proof
}

func TestStage5Recovery(t *testing.T) {
	if os.Getenv("TASKMESH_STAGE5_E2E") != "1" {
		t.Skip("需要 WP3 隔离环境")
	}
	ctx, db, ch, _ := realDispatchFixture(t)
	for _, point := range []string{"before", "after"} {
		t.Run("kill-"+point, func(t *testing.T) { verifyStage5Kill(t, ctx, db, ch, point) })
	}
	t.Run("publisher-kill", func(t *testing.T) { verifyStage5PublisherKill(t, ctx, db, ch) })
	t.Run("ack-block", func(t *testing.T) { verifyStage5Ack(t, ctx, db, ch, false) })
	t.Run("ack-forward", func(t *testing.T) { verifyStage5Ack(t, ctx, db, ch, true) })
	t.Run("delivery-limit", func(t *testing.T) { verifyStage5Limit(t, ctx, db, ch) })
	t.Run("broker-outage", func(t *testing.T) { verifyStage5Outage(t, ctx, db, ch) })
}

func verifyStage5Kill(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel, point string) {
	expected := map[string]auditMessage{}
	epoch := int64(1)
	if point == "after" {
		epoch = 2
		t.Setenv("TASKMESH_STAGE5_TEST_EPOCH", "2")
	}
	job, queue := addRouteAtEpoch(t, ctx, db, ch, "s5-"+point, 1, expected, epoch)
	var id string
	for id = range expected {
	}
	item := expected[id]
	path := filepath.Join(os.Getenv("TASKMESH_DISPATCH_EVIDENCE"), point+".sqlite")
	observer, err := journal.OpenReceiver(ctx, journal.Config{Path: path, ExecutorID: item.route})
	requireOK(t, err)
	defer observer.Close()
	// F7 的持久混合事实与 F2 共用同一个实际重启卷。
	var history journal.Receipt
	if point == "after" {
		var e map[string]any
		requireOK(t, json.Unmarshal(item.body, &e))
		e["message_id"], e["attempt_id"], e["execution_unit_id"], e["executor_session_epoch"] = "execute-999999", 999999, 999999, 1
		body, err := json.Marshal(e)
		requireOK(t, err)
		in := journal.Input{MessageID: "execute-999999", Body: body}
		got, err := observer.Receive(ctx, 2, in)
		requireOK(t, err)
		if got.Status != journal.NeedsReconcile {
			t.Fatal(got)
		}
		got, err = observer.Receive(ctx, 2, in)
		requireOK(t, err)
		if got.Status != journal.NeedsReconcile {
			t.Fatal(got)
		}
		conflict, err := observer.Receive(ctx, 2, journal.Input{MessageID: in.MessageID, Body: append([]byte(" "), in.Body...)})
		requireOK(t, err)
		if conflict.Status != journal.Conflict {
			t.Fatal(conflict)
		}
		history, err = observer.Lookup(ctx, in.MessageID)
		requireOK(t, err)
	}
	old := stage5Child(t, ctx, "consumer-"+point, item.route, path, point, 0, "")
	p := newRealPool(t, ctx, 8)
	publishStage5Message(t, ctx, p, id, item)
	marker := old.reached(t, ctx)
	brokerBefore := waitStage5Queues(t, ctx, map[string]int{queue: 0}, 1)
	var before journal.Receipt
	if point == "before" {
		if _, err = observer.Lookup(ctx, id); !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(err)
		}
	} else {
		before = journalEvidence(t, ctx, observer, id, item)
	}
	requireOK(t, old.cmd.Process.Kill())
	old.wait(t, ctx, true)
	brokerAfter := waitStage5Queues(t, ctx, map[string]int{queue: 1}, 0)
	if point == "before" {
		if _, err = observer.Lookup(ctx, id); !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(err)
		}
	} else {
		afterKill := journalEvidence(t, ctx, observer, id, item)
		if afterKill.StoredAt != before.StoredAt {
			t.Fatal(afterKill)
		}
	}
	start := time.Now()
	next := stage5Child(t, ctx, "consumer-"+point+"-new", item.route, path, "", 1, "")
	next.wait(t, ctx, false)
	result := readChildResult(t, next)
	recoverSeconds := time.Since(start).Seconds()
	after := journalEvidence(t, ctx, observer, id, item)
	if result.Volume != observer.VolumeID() || result.Stats.AckCalls != 1 || result.Stats.Redelivered != 1 {
		t.Fatal(result)
	}
	if point == "after" {
		if result.Stats.Duplicates != 1 || result.Stats.Stored != 0 || after.StoredAt != before.StoredAt {
			t.Fatal(result, after)
		}
		replay, err := observer.Lookup(ctx, "execute-999999")
		requireOK(t, err)
		if replay.StoredAt != history.StoredAt || !bytes.Equal(replay.Body, history.Body) {
			t.Fatal(replay)
		}
		current, err := observer.Pending(ctx, 2, 0, 128)
		requireOK(t, err)
		if len(current) != 1 || current[0].Envelope.MessageID != id {
			t.Fatal(current)
		}
		sqlite, err := journal.Open(ctx, path)
		requireOK(t, err)
		defer sqlite.Close()
		var conflictCount int
		requireOK(t, sqlite.QueryRowContext(ctx, "SELECT COUNT(*) FROM journal_conflicts WHERE message_id='execute-999999'").Scan(&conflictCount))
		if conflictCount != 1 || replay.State != history.State {
			t.Fatal(conflictCount, replay)
		}
	} else if result.Stats.Stored != 1 || result.Stats.Duplicates != 0 {
		t.Fatal(result)
	}
	brokerFinal := waitStage5Queues(t, ctx, map[string]int{queue: 0}, 0)
	_, err = db.ExecContext(ctx, "UPDATE jobs SET status='CANCELLING',stop_reason='fixture' WHERE id=?", job)
	requireOK(t, err)
	writeWP3(t, "s5-kill-"+point, map[string]any{"old_pid": old.cmd.Process.Pid, "old_exit": old.cmd.ProcessState.ExitCode(), "new_pid": next.cmd.Process.Pid, "new_exit": next.cmd.ProcessState.ExitCode(),
		"barrier": json.RawMessage(marker), "broker_before": brokerBefore, "broker_after_kill": brokerAfter, "broker_final": brokerFinal, "after": after, "before": before,
		"result": result, "history": history, "session_epoch": epoch, "recovery_seconds": recoverSeconds, "delivery_count": 2, "unique": 1})
	t.Logf("真实 Executor Kill %s PID %d→%d，重投 1、最终 ACK 1", point, old.cmd.Process.Pid, next.cmd.Process.Pid)
}

func verifyStage5PublisherKill(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel) {
	expected := map[string]auditMessage{}
	_, queue := addRoute(t, ctx, db, ch, "s5-f5", 1, expected)
	var id string
	for id = range expected {
	}
	item := expected[id]
	old := spawnWP3(t, ctx, "s5-controller-old", "s5-old", "after-ack")
	marker := old.reached(t, ctx)
	before := persistSnapshot(t, ctx, db, id)
	if before.Status != "CLAIMED" || before.Generation != 1 || before.Observations != 0 || countQueue(t, ch, queue) != 1 {
		t.Fatal(before)
	}
	var evidence struct{ Results []Observation }
	requireOK(t, json.Unmarshal(marker, &evidence))
	if len(evidence.Results) != 1 || evidence.Results[0].Outcome != ObservedRouted || evidence.Results[0].MessageID != id {
		t.Fatal(string(marker))
	}
	requireOK(t, old.cmd.Process.Kill())
	old.wait(t, ctx, true)
	if persistSnapshot(t, ctx, db, id) != before {
		t.Fatal("崩溃后中心事实改变")
	}
	consumer := startStage5Receiver(t, ctx, item.route, 1)
	consumer.await(t, ctx)
	original := journalEvidence(t, ctx, consumer.receiver, id, item)
	expireNaturally(t, ctx, db, id)
	next := spawnWP3(t, ctx, "s5-controller-new", "s5-new", "")
	next.wait(t, ctx, false)
	consumer.expected = 2
	consumer.await(t, ctx)
	consumer.drain(t, ctx)
	after := persistSnapshot(t, ctx, db, id)
	st := consumer.consumer.Status()
	replay := journalEvidence(t, ctx, consumer.receiver, id, item)
	if after.Status != "PUBLISHED" || after.Generation != 2 || after.Attempt != before.Attempt || after.Unit != before.Unit || after.Observations != 1 ||
		st.Delivered != 2 || st.Stored != 1 || st.Duplicates != 1 || st.AckCalls != 2 || replay.StoredAt != original.StoredAt {
		t.Fatal(after, st, replay)
	}
	facts := waitStage5Queues(t, ctx, map[string]int{queue: 0}, 0)
	writeWP3(t, "s5-f5", map[string]any{"old_pid": old.cmd.Process.Pid, "old_exit": old.cmd.ProcessState.ExitCode(), "new_pid": next.cmd.Process.Pid, "new_exit": next.cmd.ProcessState.ExitCode(),
		"before": before, "after": after, "broker": facts, "consumer": st, "receipt": replay, "first_publish": json.RawMessage(marker)})
	t.Logf("Stage4 Controller Kill PID %d→%d；两个正式发布、两次消费、一个 Journal", old.cmd.Process.Pid, next.cmd.Process.Pid)
}

func stopStage5Fixture(t *testing.T, ctx context.Context, db *sql.DB, job int64) {
	t.Helper()
	_, err := db.ExecContext(ctx, "UPDATE jobs SET status='CANCELLING',stop_reason='stage5_fixture' WHERE id=?", job)
	requireOK(t, err)
}
