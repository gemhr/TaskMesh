package session

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"

	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/control"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func real(t *testing.T) (context.Context, *sql.DB, string) {
	t.Helper()
	dir := os.Getenv("TASKMESH_SESSION_EVIDENCE")
	if dir == "" || !strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), "tm-stage6-wp") && !strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), "tm-stage7-wp") && !strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), "tm-stage8-wp1-") && !strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), "tm-stage8-wp2-") && !strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), "tm-stage8-wp3-") && !strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), "tm-stage9-wp1-") && !strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), "tm-stage9-wp2-") && !strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), "tm-stage9-wp3-") {
		t.Skip("需要 Stage6 隔离基础设施")
	}
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(stop)
	cfg, err := mysql.FromEnv()
	must(t, err)
	cfg.InterpolateParams = true
	db, err := mysql.Open(ctx, cfg)
	must(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return ctx, db, dir
}

type process struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
	log  string
}

func spawn(t *testing.T, ctx context.Context, dir, label, binary string, env ...string) *process {
	t.Helper()
	logfile := filepath.Join(dir, label+".log")
	out, err := os.Create(logfile)
	must(t, err)
	cmd := exec.CommandContext(ctx, filepath.Join(dir, binary+".exe"))
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = out, out
	must(t, cmd.Start())
	p := &process{cmd: cmd, done: make(chan struct{}), log: logfile}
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
func (p *process) kill(t *testing.T) {
	t.Helper()
	must(t, p.cmd.Process.Kill())
	<-p.done
	if p.err == nil {
		t.Fatal("进程未异常退出")
	}
}
func wait(t *testing.T, ctx context.Context, limit time.Duration, cond func() bool) {
	t.Helper()
	local, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	for !cond() {
		select {
		case <-local.Done():
			t.Fatal(local.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}
func (p *process) ready(t *testing.T, ctx context.Context, pattern string) {
	t.Helper()
	wait(t, ctx, 35*time.Second, func() bool {
		data, _ := os.ReadFile(p.log)
		select {
		case <-p.done:
			t.Fatalf("%v %s", p.err, data)
		default:
		}
		return strings.Contains(string(data), pattern)
	})
}
func client(t *testing.T, target string) pb.ExecutorControlClient {
	t.Helper()
	c, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return pb.NewExecutorControlClient(c)
}
func request(id string, i int) *pb.RegisterExecutorRequest {
	volume := sha256.Sum256([]byte("volume:" + id))
	instance := sha256.Sum256([]byte(fmt.Sprintf("instance:%s:%d", id, i)))
	key := sha256.Sum256([]byte(fmt.Sprintf("fixture credential:%s:%d", id, i)))
	return &pb.RegisterExecutorRequest{ExecutorId: id, VolumeId: fmt.Sprintf("%x", volume[:16]), InstanceId: fmt.Sprintf("%x", instance[:16]), Credential: key[:], Capabilities: "INDEPENDENT"}
}
func heart(r *pb.RegisterExecutorRequest, s *pb.ExecutorSession) *pb.HeartbeatRequest {
	return &pb.HeartbeatRequest{ExecutorId: r.ExecutorId, SessionEpoch: s.SessionEpoch, InstanceId: r.InstanceId, Credential: r.Credential}
}
func evidence(t *testing.T, dir, name string, v any) {
	t.Helper()
	content, err := json.MarshalIndent(v, "", "  ")
	must(t, err)
	must(t, os.WriteFile(filepath.Join(dir, name+".json"), content, 0600))
}

// 服务端故障屏障确认真实 MySQL 已提交，再丢弃首个成功结果。
type loseResponse struct {
	*Service
	once sync.Once
}

func (s *loseResponse) RegisterExecutor(ctx context.Context, r *pb.RegisterExecutorRequest) (*pb.ExecutorSession, error) {
	v, err := s.Service.RegisterExecutor(ctx, r)
	if err != nil {
		return nil, err
	}
	lost := false
	if r.ExecutorId == "stage6-response" {
		s.once.Do(func() { lost = true })
	}
	if lost {
		return nil, status.Error(codes.Unavailable, "fixture suppressed committed reply")
	}
	return v, nil
}
func TestSessionRealTransactions(t *testing.T) {
	ctx, db, dir := real(t)
	addresses := make(chan string, 1)
	svc := &loseResponse{Service: New(db)}
	go func() {
		_ = control.Serve(ctx, "127.0.0.1:0", time.Second, func(a string) { addresses <- a }, func(s *grpc.Server) { pb.RegisterExecutorControlServer(s, svc) })
	}()
	c := client(t, <-addresses)
	r := request("stage6-response", 1)
	_, err := c.RegisterExecutor(ctx, r)
	if status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
	var committed, history int64
	must(t, db.QueryRowContext(ctx, "SELECT session_epoch FROM executor_nodes WHERE id=?", r.ExecutorId).Scan(&committed))
	s, err := c.RegisterExecutor(ctx, r)
	must(t, err)
	other := request(r.ExecutorId, 2)
	_, err = c.RegisterExecutor(ctx, other)
	if status.Code(err) != codes.AlreadyExists || s.SessionEpoch != committed || committed != 1 {
		t.Fatal(err, s, committed)
	}
	wrong := request(r.ExecutorId, 3)
	wrong.VolumeId = request("wrong-volume", 1).VolumeId
	_, err = c.RegisterExecutor(ctx, wrong)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	cross := request("cross-id", 1)
	cross.VolumeId = r.VolumeId
	_, err = c.RegisterExecutor(ctx, cross)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	_, err = c.Heartbeat(ctx, heart(r, s))
	must(t, err)
	invalid := heart(r, s)
	invalid.Credential = other.Credential
	_, err = c.Heartbeat(ctx, invalid)
	if status.Code(err) != codes.PermissionDenied {
		t.Fatal(err)
	}
	var wins, losses int
	results := make(chan codes.Code, 12)
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() { _, err := c.RegisterExecutor(ctx, request("stage6-race", i)); results <- status.Code(err) })
	}
	wg.Wait()
	close(results)
	for code := range results {
		switch code {
		case codes.OK:
			wins++
		case codes.AlreadyExists:
			losses++
		default:
			t.Fatal(code)
		}
	}
	if wins != 1 || losses != 11 {
		t.Fatal(wins, losses)
	}
	wait(t, ctx, 18*time.Second, func() bool {
		var expired bool
		must(t, db.QueryRowContext(ctx, "SELECT lease_until<=UTC_TIMESTAMP(6) FROM executor_nodes WHERE id=?", r.ExecutorId).Scan(&expired))
		return expired
	})
	_, err = c.Heartbeat(ctx, heart(r, s))
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	next, err := c.RegisterExecutor(ctx, other)
	must(t, err)
	if next.SessionEpoch != 2 {
		t.Fatal(next)
	}
	_, err = c.RegisterExecutor(ctx, r)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	_, err = c.Heartbeat(ctx, heart(r, s))
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM executor_registrations WHERE executor_id=?", r.ExecutorId).Scan(&history))
	if history != 2 {
		t.Fatal(history)
	}
	evidence(t, dir, "transaction", map[string]any{"first_committed": committed, "replay_epoch": s.SessionEpoch, "takeover": next.SessionEpoch, "history": history, "winners": wins, "rejected": losses, "fault": "server suppressed committed reply"})
}

func TestSessionRealProcesses(t *testing.T) {
	ctx, db, dir := real(t)
	const id = "stage6-executor"
	path := filepath.Join(dir, "resident.sqlite")
	server := spawn(t, ctx, dir, "controller-first", "controller", "TASKMESH_PROVISION_EXECUTOR_ID="+id)
	server.ready(t, ctx, `"msg":"service_started"`)
	execEnv := []string{"TASKMESH_EXECUTOR_ID=" + id, "TASKMESH_JOURNAL_PATH=" + path}
	first := spawn(t, ctx, dir, "executor-first", "executor", execEnv...)
	first.ready(t, ctx, `"msg":"service_started"`)
	observer, err := journal.OpenReceiver(ctx, journal.Config{Path: path, ExecutorID: id})
	must(t, err)
	defer observer.Close()
	var volume string
	var epoch int64
	var lease string
	readSession := func() {
		must(t, db.QueryRowContext(ctx, `SELECT b.volume_id,n.session_epoch,CAST(n.lease_until AS CHAR)
  FROM executor_bindings b JOIN executor_nodes n ON n.id=b.executor_id WHERE n.id=?`, id).Scan(&volume, &epoch, &lease))
	}
	readSession()
	if volume != observer.VolumeID() || epoch != 1 {
		t.Fatal(volume, epoch)
	}
	send := func(key string) (string, []byte) {
		g := generation.New(db)
		plan := generation.Plan{ExecutorID: id, Items: []string{key}}
		job, e := g.Accept(ctx, "stage6", key, plan)
		must(t, e)
		must(t, g.Initialize(ctx, job, plan, 1))
		_, e = g.GenerateJob(ctx, nil, job, generation.PipelineOptions{Workers: 1, QueueCapacity: 1, Lease: time.Minute})
		must(t, e)
		pool, e := broker.NewPublishPool(ctx, broker.PoolConfig{Connections: 1, Channels: 1, Window: 8, GlobalWindow: 8, ConfirmTimeout: 5 * time.Second, IOTimeout: 3 * time.Second})
		must(t, e)
		defer pool.Close(ctx)
		cfg := outbox.DefaultDispatchConfig(key)
		cfg.StopWhenIdle = true
		d, e := outbox.NewDispatcher(outbox.New(db), pool, cfg)
		must(t, e)
		stats, e := d.Run(ctx)
		must(t, e)
		if stats.Published != 1 {
			t.Fatal(stats)
		}
		var message string
		var body []byte
		must(t, db.QueryRowContext(ctx, `SELECT o.message_id,o.envelope FROM outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id
 JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=? AND o.status='PUBLISHED'`, job).Scan(&message, &body))
		return message, body
	}
	message, body := send("initial")
	var receipt journal.Receipt
	wait(t, ctx, 8*time.Second, func() bool {
		receipt, err = observer.Lookup(ctx, message)
		return err == nil && receipt.State == "REGISTERED"
	})
	if !bytes.Equal(receipt.Body, body) || receipt.Envelope.Epoch != 1 || receipt.State != "REGISTERED" {
		t.Fatal(receipt)
	}
	queue := "taskmesh.executor." + id + ".commands.v1"
	checkQueue(t, ctx, queue, 0, 0)
	oldLease := lease
	server.kill(t)
	time.Sleep(6 * time.Second)
	secondServer := spawn(t, ctx, dir, "controller-second", "controller", "TASKMESH_PROVISION_EXECUTOR_ID="+id)
	secondServer.ready(t, ctx, `"msg":"service_started"`)
	wait(t, ctx, 8*time.Second, func() bool { readSession(); return lease > oldLease })
	if epoch != 1 {
		t.Fatal(epoch)
	}
	first.kill(t)
	oldMessage, oldBody := send("old-epoch")
	second := spawn(t, ctx, dir, "executor-second", "executor", execEnv...)
	second.ready(t, ctx, `"epoch":2`)
	wait(t, ctx, 10*time.Second, func() bool {
		disposed, e := observer.HistoricalAck(ctx, oldMessage)
		return e == nil && disposed
	})
	checkQueue(t, ctx, queue, 0, 0)
	newMessage, newBody := send("after-reconcile")
	wait(t, ctx, 8*time.Second, func() bool {
		x, e := observer.Lookup(ctx, newMessage)
		return e == nil && x.State == "REGISTERED" && bytes.Equal(x.Body, newBody)
	})
	original, err := observer.Lookup(ctx, message)
	must(t, err)
	held, err := observer.Lookup(ctx, oldMessage)
	must(t, err)
	pending, err := observer.Pending(ctx, 2, 0, 8)
	must(t, err)
	readSession()
	if original.StoredAt != receipt.StoredAt || !bytes.Equal(held.Body, oldBody) || len(pending) != 0 || epoch != 2 || volume != observer.VolumeID() {
		t.Fatal(original, held, pending, epoch)
	}
	const activeID = "stage6-liveguard"
	conn, err := broker.Dial(ctx, 3*time.Second)
	must(t, err)
	defer conn.CloseDeadline(time.Now().Add(time.Second))
	admin, err := conn.Channel()
	must(t, err)
	activeQueue, err := broker.Declare(admin, activeID)
	must(t, err)
	active := spawn(t, ctx, dir, "executor-liveguard", "executor", "TASKMESH_EXECUTOR_ID="+activeID,
		"TASKMESH_JOURNAL_PATH="+filepath.Join(dir, "liveguard.sqlite"))
	active.ready(t, ctx, `"msg":"service_started"`)
	consumerPresence(t, ctx, activeQueue, 1)
	secondServer.kill(t)
	wait(t, ctx, 18*time.Second, func() bool {
		select {
		case <-second.done:
			return true
		default:
			return false
		}
	})
	wait(t, ctx, 18*time.Second, func() bool {
		select {
		case <-active.done:
			return true
		default:
			return false
		}
	})
	consumerPresence(t, ctx, activeQueue, 0)
	if second.err == nil || active.err == nil {
		t.Fatal("失权未关闭")
	}
	checkQueue(t, ctx, queue, 0, 0)
	evidence(t, dir, "processes", map[string]any{"controller_old": server.cmd.Process.Pid, "controller_new": secondServer.cmd.Process.Pid,
		"executor_old": first.cmd.Process.Pid, "executor_new": second.cmd.Process.Pid, "controller_exit": server.cmd.ProcessState.ExitCode(), "executor_exit": first.cmd.ProcessState.ExitCode(),
		"lost_exit": second.cmd.ProcessState.ExitCode(), "active_executor_pid": active.cmd.Process.Pid, "active_lost_exit": active.cmd.ProcessState.ExitCode(), "volume": volume, "epoch": epoch, "first_receipt": original, "old_epoch_receipt": held, "queue_ready": 0, "queue_unacked": 0})
}

func checkQueue(t *testing.T, ctx context.Context, queue string, ready, unacked int) {
	t.Helper()
	target := fmt.Sprintf("%s\t%d\t%d", queue, ready, unacked)
	wait(t, ctx, 15*time.Second, func() bool {
		out, err := exec.CommandContext(ctx, "docker", "exec", os.Getenv("TASKMESH_SESSION_BROKER"), "rabbitmqctl", "-q", "list_queues", "name", "messages_ready", "messages_unacknowledged", "--no-table-headers").CombinedOutput()
		must(t, err)
		return strings.Contains(string(out), target)
	})
}

func consumerPresence(t *testing.T, ctx context.Context, queue string, count int) {
	t.Helper()
	target := fmt.Sprintf("%s\t%d", queue, count)
	wait(t, ctx, 12*time.Second, func() bool {
		out, err := exec.CommandContext(ctx, "docker", "exec", os.Getenv("TASKMESH_SESSION_BROKER"), "rabbitmqctl", "-q", "list_queues", "name", "consumers", "--no-table-headers").CombinedOutput()
		must(t, err)
		return strings.Contains(string(out), target)
	})
}
