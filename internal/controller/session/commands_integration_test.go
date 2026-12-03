package session

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/executor"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/control"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type commandFault struct {
	*Service
	receipt, grant, history atomic.Bool
}

func (s *commandFault) RecordReceipt(ctx context.Context, r *pb.CommandReceipt) (*pb.ReceiptDecision, error) {
	v, err := s.Service.RecordReceipt(ctx, r)
	if err == nil && s.receipt.CompareAndSwap(true, false) {
		return nil, status.Error(codes.Unavailable, "fixture suppressed committed receipt")
	}
	return v, err
}
func (s *commandFault) AuthorizeStart(ctx context.Context, r *pb.AuthorizeStartRequest) (*pb.StartGrant, error) {
	v, err := s.Service.AuthorizeStart(ctx, r)
	if err == nil && s.grant.CompareAndSwap(true, false) {
		return nil, status.Error(codes.DeadlineExceeded, "fixture suppressed committed grant")
	}
	return v, err
}
func (s *commandFault) ReconcileExecution(ctx context.Context, r *pb.CommandReceipt) (*pb.ReceiptDecision, error) {
	v, err := s.Service.ReconcileExecution(ctx, r)
	if err == nil && s.history.CompareAndSwap(true, false) {
		return nil, status.Error(codes.Unavailable, "fixture suppressed committed historical decision")
	}
	return v, err
}

func serveFixture(t *testing.T, ctx context.Context, svc pb.ExecutorControlServer) string {
	t.Helper()
	addresses := make(chan string, 1)
	failed := make(chan error, 1)
	go func() {
		failed <- control.Serve(ctx, "127.0.0.1:0", time.Second, func(a string) { addresses <- a },
			func(s *grpc.Server) { pb.RegisterExecutorControlServer(s, svc) })
	}()
	select {
	case a := <-addresses:
		return a
	case err := <-failed:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return ""
}

func authIdentity(r *pb.RegisterExecutorRequest, s *pb.ExecutorSession) *pb.SessionIdentity {
	return &pb.SessionIdentity{ExecutorId: r.ExecutorId, VolumeId: r.VolumeId, InstanceId: r.InstanceId, Credential: r.Credential, SessionEpoch: s.SessionEpoch}
}

func planCommands(t *testing.T, ctx context.Context, db *sql.DB, id, key string, n int) int64 {
	t.Helper()
	g := generation.New(db)
	items := make([]string, n)
	for i := range items {
		items[i] = fmt.Sprint(i + 1)
	}
	plan := generation.Plan{ExecutorID: id, Items: items}
	job, err := g.Accept(ctx, "stage6-wp2", key, plan)
	must(t, err)
	must(t, g.Initialize(ctx, job, plan, min(1000, n)))
	_, err = g.GenerateJob(ctx, nil, job, generation.PipelineOptions{Workers: 2, QueueCapacity: 2, Lease: time.Minute})
	must(t, err)
	return job
}

func wireReceipt(i *pb.SessionIdentity, c outbox.Claim, seq int64) *pb.CommandReceipt {
	digest := sha256.Sum256(c.Envelope)
	return &pb.CommandReceipt{Session: i, MessageId: c.MessageID, JournalSeq: seq, BodySha256: digest[:],
		OriginalEpoch: c.ExecutorEpoch, ExecutionUnitId: c.UnitID, AttemptId: c.AttemptID}
}

func expectControl(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("得到 %v，预期 %s", err, code)
	}
}

func TestCommandRealAuthorities(t *testing.T) {
	ctx, db, dir := real(t)
	fault := &commandFault{Service: New(db)}
	c := client(t, serveFixture(t, ctx, fault))
	const id = "stage6-commands"
	journalPath := filepath.Join(dir, "wp2-authority.sqlite")
	local, err := journal.OpenReceiver(ctx, journal.Config{Path: journalPath, ExecutorID: id})
	must(t, err)
	defer func() { _ = local.Close() }()
	r := request(id, 1)
	r.VolumeId = local.VolumeID()
	original, err := c.RegisterExecutor(ctx, r)
	must(t, err)
	identity := authIdentity(r, original)
	job := planCommands(t, ctx, db, id, "commands", 5)
	store := outbox.New(db)
	claims, _, err := store.ClaimBatch(ctx, "wp2-fault", 5, 5*time.Minute)
	must(t, err)
	if len(claims) != 5 {
		t.Fatal(len(claims))
	}
	conn, err := broker.Dial(ctx, 3*time.Second)
	must(t, err)
	defer conn.CloseDeadline(time.Now().Add(time.Second))
	ch, err := conn.Channel()
	must(t, err)
	queue, err := broker.Declare(ch, id)
	must(t, err)
	pool, err := broker.NewPublishPool(ctx, broker.PoolConfig{Connections: 1, Channels: 1, Window: 8, GlobalWindow: 8, ConfirmTimeout: 5 * time.Second, IOTimeout: 3 * time.Second})
	must(t, err)
	defer pool.Close(ctx)
	wait(t, ctx, 5*time.Second, func() bool { return pool.Status().Slots[0].Ready })
	for _, claim := range claims {
		results, err := pool.Submit(ctx, broker.PublishRequest{MessageID: claim.MessageID, Exchange: broker.Exchange, RoutingKey: id, Body: claim.Envelope})
		must(t, err)
		if res := <-results; res.Status != broker.Routed {
			t.Fatal(res)
		}
	}
	consumer, err := executor.NewCommandConsumer(local, broker.ConsumerSession{ExecutorID: id, VolumeID: local.VolumeID(), Epoch: original.SessionEpoch}, broker.DefaultConsumerConfig())
	must(t, err)
	receiveCtx, stopReceive := context.WithCancel(ctx)
	defer stopReceive()
	consumerDone := make(chan error, 1)
	go func() { consumerDone <- consumer.RunAuthorized(receiveCtx, receiveCtx) }()
	seen := map[string]journal.Receipt{}
	for _, claim := range claims {
		wait(t, ctx, 5*time.Second, func() bool {
			x, err := local.Lookup(ctx, claim.MessageID)
			if err != nil {
				return false
			}
			seen[claim.MessageID] = x
			return true
		})
	}
	checkQueue(t, ctx, queue, 0, 0)
	stopReceive()
	<-consumerDone
	x := seen[claims[0].MessageID]
	first := wireReceipt(identity, claims[0], x.Seq)
	bad := proto.CloneOf(first)
	bad.BodySha256[0] ^= 1
	_, err = c.RecordReceipt(ctx, bad)
	expectControl(t, err, codes.DataLoss)
	bad = proto.CloneOf(first)
	bad.Session.VolumeId = request("different-volume", 1).VolumeId
	_, err = c.RecordReceipt(ctx, bad)
	expectControl(t, err, codes.PermissionDenied)
	fake := request("different-executor", 1)
	other, err := c.RegisterExecutor(ctx, fake)
	must(t, err)
	bad = proto.CloneOf(first)
	bad.Session = authIdentity(fake, other)
	_, err = c.RecordReceipt(ctx, bad)
	expectControl(t, err, codes.PermissionDenied)
	fault.receipt.Store(true)
	_, err = c.RecordReceipt(ctx, first)
	expectControl(t, err, codes.Unavailable)
	var centerState, outboxState string
	must(t, db.QueryRowContext(ctx, `SELECT a.status,o.status FROM execution_receipts r JOIN execution_attempts a ON a.id=r.attempt_id
  JOIN outbox_events o USING(message_id) WHERE r.message_id=?`, first.MessageId).Scan(&centerState, &outboxState))
	if centerState != "RECEIVED" || outboxState != "CLAIMED" {
		t.Fatal(centerState, outboxState)
	}
	must(t, local.Close())
	local, err = journal.OpenReceiver(ctx, journal.Config{Path: journalPath, ExecutorID: id})
	must(t, err)
	manager := executor.NewCommandControl(ctx, c, local, identity)
	must(t, manager.RegisterReceipt(ctx, x))
	x, err = local.Lookup(ctx, first.MessageId)
	must(t, err)
	if x.State != "REGISTERED" {
		t.Fatal(x.State)
	}
	verdict, _, err := store.SettleBatch(ctx, []outbox.Observation{{Ownership: claims[0].Ownership, Outcome: outbox.ObservedRouted}})
	must(t, err)
	if verdict[0].Decision != outbox.Updated {
		t.Fatal(verdict)
	}
	start := &pb.AuthorizeStartRequest{Receipt: first, RequestId: fmt.Sprintf("%x", sha256.Sum256([]byte(r.VolumeId+":"+first.MessageId)))[:32]}
	badStart := proto.CloneOf(start)
	badStart.Receipt.Session.Credential[0] ^= 1
	_, err = c.AuthorizeStart(ctx, badStart)
	expectControl(t, err, codes.PermissionDenied)
	fault.grant.Store(true)
	_, err = c.AuthorizeStart(ctx, start)
	expectControl(t, err, codes.DeadlineExceeded)
	var launch string
	must(t, db.QueryRowContext(ctx, `SELECT launch_id FROM execution_start_grants WHERE attempt_id=?`, first.AttemptId).Scan(&launch))
	if launch == "" {
		t.Fatal("未发现提交授权")
	}
	localState, err := local.Lookup(ctx, first.MessageId)
	must(t, err)
	if localState.State != "REGISTERED" {
		t.Fatal(localState)
	}
	must(t, local.Close())
	local, err = journal.OpenReceiver(ctx, journal.Config{Path: journalPath, ExecutorID: id})
	must(t, err)
	manager = executor.NewCommandControl(ctx, c, local, identity)
	grant, _, err := manager.AuthorizeStart(ctx, x)
	must(t, err)
	if grant.LaunchId != launch {
		t.Fatal(grant)
	}
	var wg sync.WaitGroup
	var replay, conflict atomic.Int32
	for i := range 6 {
		wg.Go(func() {
			req := proto.CloneOf(start)
			if i%2 == 1 {
				req.RequestId = fmt.Sprintf("%032x", i)
			}
			got, err := c.AuthorizeStart(ctx, req)
			if err == nil && got.LaunchId == launch {
				replay.Add(1)
			}
			if status.Code(err) == codes.AlreadyExists {
				conflict.Add(1)
			}
		})
	}
	wg.Wait()
	if replay.Load() != 3 || conflict.Load() != 3 {
		t.Fatal(replay.Load(), conflict.Load())
	}
	saved, err := local.Lookup(ctx, first.MessageId)
	must(t, err)
	reqID, storedLaunch, err := local.StartIdentity(ctx, saved.Seq)
	must(t, err)
	if saved.State != "AUTHORIZED" || reqID != start.RequestId || storedLaunch != launch {
		t.Fatal(saved.State, storedLaunch)
	}

	firstRace := wireReceipt(identity, claims[3], seen[claims[3].MessageID].Seq)
	_, err = c.RecordReceipt(ctx, firstRace)
	must(t, err)
	var firstWins, firstConflicts atomic.Int32
	barrier := make(chan struct{})
	for i := range 4 {
		wg.Go(func() {
			<-barrier
			_, err := c.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: firstRace, RequestId: fmt.Sprintf("%032x", 100+i)})
			switch status.Code(err) {
			case codes.OK:
				firstWins.Add(1)
			case codes.AlreadyExists:
				firstConflicts.Add(1)
			}
		})
	}
	close(barrier)
	wg.Wait()
	if firstWins.Load() != 1 || firstConflicts.Load() != 3 {
		t.Fatal(firstWins.Load(), firstConflicts.Load())
	}
	second := wireReceipt(identity, claims[1], seen[claims[1].MessageID].Seq)
	third := wireReceipt(identity, claims[2], seen[claims[2].MessageID].Seq)
	// 测试夹具模拟尚未交付的停止/换代事务，采用正式 Job 锁序。
	tx, err := db.BeginTx(ctx, nil)
	must(t, err)
	_, err = tx.ExecContext(ctx, "UPDATE jobs SET stop_reason='fixture stop' WHERE id=?", job)
	must(t, err)
	blocked := make(chan error, 1)
	go func() { _, err := c.AuthorizeStart(ctx, start); blocked <- err }()
	select {
	case err := <-blocked:
		t.Fatalf("T7 跳过 Job 锁: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	must(t, tx.Commit())
	expectControl(t, <-blocked, codes.FailedPrecondition)
	decision, err := c.RecordReceipt(ctx, second)
	must(t, err)
	if decision.Kind != pb.ReceiptDecision_VOID {
		t.Fatal(decision)
	}
	// 另两个独立 Job，分别覆盖旧 Attempt 更换和尚在运行计划中的历史撤销。
	activeJob := planCommands(t, ctx, db, id, "historical-active", 2)
	nextClaims, _, err := store.ClaimBatch(ctx, "wp2-historical", 2, 5*time.Minute)
	must(t, err)
	if len(nextClaims) != 2 {
		t.Fatal(len(nextClaims))
	}
	sent, err := pool.Submit(ctx, broker.PublishRequest{MessageID: nextClaims[0].MessageID, Exchange: broker.Exchange, RoutingKey: id, Body: nextClaims[0].Envelope})
	must(t, err)
	if res := <-sent; res.Status != broker.Routed {
		t.Fatal(res)
	}
	beforeAck, err := conn.Channel()
	must(t, err)
	var oldDelivery journal.Receipt
	must(t, beforeAck.Qos(1, 0, false))
	pendingDelivery, err := beforeAck.Consume(queue, "wp2-pre-ack", false, false, false, false, nil)
	must(t, err)
	select {
	case d := <-pendingDelivery:
		if d.MessageId != nextClaims[0].MessageID {
			t.Fatal(d.MessageId)
		}
		_, err = local.Receive(ctx, 1, journal.Input{MessageID: d.MessageId, Body: d.Body})
		must(t, err)
		oldDelivery, err = local.Lookup(ctx, d.MessageId)
		must(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("旧命令未交付")
	}
	history := wireReceipt(identity, nextClaims[0], oldDelivery.Seq)
	replaced := wireReceipt(identity, nextClaims[1], int64(101))
	decision, err = c.RecordReceipt(ctx, replaced)
	must(t, err)
	if decision.Kind != pb.ReceiptDecision_REGISTERED {
		t.Fatal(decision)
	}
	tx, err = db.BeginTx(ctx, nil)
	must(t, err)
	_, err = tx.ExecContext(ctx, "UPDATE execution_units SET current_attempt_id=NULL WHERE id=?", replaced.ExecutionUnitId)
	must(t, err)
	go func() {
		_, err := c.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: replaced, RequestId: start.RequestId})
		blocked <- err
	}()
	select {
	case err := <-blocked:
		t.Fatalf("T7 跳过 Unit 锁: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	must(t, tx.Commit())
	expectControl(t, <-blocked, codes.FailedPrecondition)
	// 登记仍有效的旧尝试，再用隔离事务推进 DB Lease。
	decision, err = c.RecordReceipt(ctx, history)
	must(t, err)
	if decision.Kind != pb.ReceiptDecision_REGISTERED {
		t.Fatal(decision)
	}
	tx, err = db.BeginTx(ctx, nil)
	must(t, err)
	_, err = tx.ExecContext(ctx, "UPDATE executor_nodes SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", id)
	must(t, err)
	successor := request(id, 2)
	successor.VolumeId = r.VolumeId
	type takeover struct {
		session *pb.ExecutorSession
		err     error
	}
	takeovers := make(chan takeover, 1)
	go func() {
		next, err := c.RegisterExecutor(ctx, successor)
		takeovers <- takeover{next, err}
	}()
	go func() {
		_, err := c.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: history, RequestId: start.RequestId})
		blocked <- err
	}()
	select {
	case err := <-blocked:
		t.Fatalf("T7 跳过节点锁: %v", err)
	case next := <-takeovers:
		t.Fatalf("注册跳过节点锁: %v", next.err)
	case <-time.After(100 * time.Millisecond):
	}
	must(t, tx.Commit())
	expectControl(t, <-blocked, codes.FailedPrecondition)
	next := <-takeovers
	must(t, next.err)
	session2 := next.session
	if session2.SessionEpoch != 2 {
		t.Fatal(session2)
	}
	identity2 := authIdentity(successor, session2)
	_, err = c.AuthorizeStart(ctx, start)
	expectControl(t, err, codes.FailedPrecondition)
	third.Session = identity2
	d, err := c.ReconcileExecution(ctx, third)
	must(t, err)
	if d.Kind != pb.ReceiptDecision_VOID {
		t.Fatal(d)
	}
	observed := proto.CloneOf(first)
	observed.Session = identity2
	d, err = c.ReconcileExecution(ctx, observed)
	must(t, err)
	if d.Kind != pb.ReceiptDecision_OBSERVE_ONLY || d.HistoricalLaunchId != launch {
		t.Fatal(d)
	}
	history.Session = identity2
	fault.history.Store(true)
	_, err = c.ReconcileExecution(ctx, history)
	expectControl(t, err, codes.Unavailable)
	must(t, db.QueryRowContext(ctx, "SELECT status FROM execution_attempts WHERE id=?", history.AttemptId).Scan(&centerState))
	if centerState != "REVOKED" {
		t.Fatal(centerState)
	}
	d, err = c.ReconcileExecution(ctx, history)
	must(t, err)
	if d.Kind != pb.ReceiptDecision_VOID {
		t.Fatal(d)
	}
	replaced.Session = identity2
	d, err = c.ReconcileExecution(ctx, replaced)
	must(t, err)
	if d.Kind != pb.ReceiptDecision_VOID {
		t.Fatal(d)
	}
	manager = executor.NewCommandControl(ctx, c, local, identity2)
	must(t, manager.RegisterReceipt(ctx, oldDelivery))
	checkQueue(t, ctx, queue, 0, 1)
	// 关闭原 Channel 模拟裁决提交后的连接消失。该窗口无需修改生产 ACK 逻辑。
	must(t, beforeAck.Close())
	checkQueue(t, ctx, queue, 1, 0)
	replayConsumer, err := executor.NewCommandConsumer(local, broker.ConsumerSession{ExecutorID: id, VolumeID: local.VolumeID(), Epoch: 2}, broker.DefaultConsumerConfig())
	must(t, err)
	replayCtx, stopReplay := context.WithCancel(ctx)
	defer stopReplay()
	replayDone := make(chan error, 1)
	go func() { replayDone <- replayConsumer.RunAuthorized(replayCtx, replayCtx) }()
	checkQueue(t, ctx, queue, 0, 0)
	wait(t, ctx, 5*time.Second, func() bool { return replayConsumer.Status().AckCalls == 1 && replayConsumer.Status().Redelivered == 1 })
	stopReplay()
	<-replayDone
	evidence(t, dir, "wp2-authorities", map[string]any{"job": job, "active_job": activeJob, "message": first.MessageId, "attempt": first.AttemptId,
		"pre_t6": "CLAIMED -> RECEIVED -> PUBLISHED", "launch": launch, "replays": replay.Load(), "conflicts": conflict.Load(), "first_grant_winners": firstWins.Load(), "first_grant_conflicts": firstConflicts.Load(), "takeover_race": "node lease advanced under exclusive lock; old T7 rejected and new epoch committed",
		"historical_epoch": 2, "historical_revoked": history.AttemptId, "receipt_sha256": fmt.Sprintf("%x", first.BodySha256), "volume": local.VolumeID(),
		"receipt_fault": "committed then suppressed", "grant_fault": "committed then suppressed", "history_fault": "revocation committed then suppressed", "historical_channel_loss": "SQLite decision persisted -> channel closed without ACK -> Broker redelivered -> consumer ACK"})
}
