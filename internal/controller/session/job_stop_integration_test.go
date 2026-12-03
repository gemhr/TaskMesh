package session

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/executor"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type stopHTTP struct {
	address     string
	write, read string
}

func newStopHTTP(t *testing.T) stopHTTP {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	address := l.Addr().String()
	must(t, l.Close())
	return stopHTTP{address: address, write: rand.Text() + rand.Text(), read: rand.Text() + rand.Text()}
}

func (h stopHTTP) start(t *testing.T, ctx context.Context, dir, label string, enabled bool) *process {
	write := ""
	if enabled {
		write = h.write
	}
	p := spawn(t, ctx, dir, label, "api", "TASKMESH_HTTP_ADDR="+h.address, "TASKMESH_JOB_STOP_TOKEN="+write, "TASKMESH_JOB_READ_TOKEN="+h.read)
	p.ready(t, ctx, `"msg":"service_started"`)
	return p
}

func (h stopHTTP) post(ctx context.Context, client *http.Client, job int64, token, key, reason string) (int, jobstop.Fact, error) {
	var f jobstop.Fact
	body, err := json.Marshal(map[string]string{"reason": reason})
	if err != nil {
		return 0, f, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", fmt.Sprintf("http://%s/v1/jobs/%d/cancel", h.address, job), strings.NewReader(string(body)))
	if err != nil {
		return 0, f, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", key)
	res, err := client.Do(req)
	if err != nil {
		return 0, f, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusAccepted {
		err = json.NewDecoder(res.Body).Decode(&f)
	}
	return res.StatusCode, f, err
}

func (h stopHTTP) require(t *testing.T, ctx context.Context, job int64, token, key, reason string, want int) jobstop.Fact {
	t.Helper()
	code, f, err := h.post(ctx, http.DefaultClient, job, token, key, reason)
	must(t, err)
	if code != want {
		t.Fatalf("job=%d HTTP=%d want=%d", job, code, want)
	}
	return f
}

var errTestResponseLost = errors.New("fixture discarded committed HTTP response")

type stopResponseLost struct{}

func (stopResponseLost) RoundTrip(req *http.Request) (*http.Response, error) {
	res, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	_, err = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	if err != nil {
		return nil, err
	}
	if res.StatusCode != 202 {
		return nil, fmt.Errorf("discard expected HTTP 202, got %d", res.StatusCode)
	}
	return nil, errTestResponseLost
}

func startStopController(t *testing.T, ctx context.Context, dir, label string) *process {
	p := spawn(t, ctx, dir, label, "controller")
	p.ready(t, ctx, `"msg":"service_started"`)
	return p
}

func TestJobStopRealAdmission(t *testing.T) {
	ctx, db, dir := real(t)
	h := newStopHTTP(t)
	api := h.start(t, ctx, dir, "stop-api-disabled", false)
	g := generation.New(db)
	plan := generation.Plan{ExecutorID: "stop-admission", Items: []string{"first", "not-generated", "also-not-generated"}}
	pre, err := g.Accept(ctx, "stage8", "premanifest", plan)
	must(t, err)
	h.require(t, ctx, pre, h.write, "pre", "no manifest", 404)
	api.kill(t)
	api = h.start(t, ctx, dir, "stop-api-original", true)
	h.require(t, ctx, pre, "", "pre", "no manifest", 401)
	h.require(t, ctx, pre, h.read, "pre", "no manifest", 401)
	h.require(t, ctx, pre, h.write, "", "no manifest", 400)
	h.require(t, ctx, 9223372036854775807, h.write, "missing", "missing", 404)
	terminal, err := g.Accept(ctx, "stage8", "terminal", plan)
	must(t, err)
	_, err = db.ExecContext(ctx, "UPDATE jobs SET status='COMPLETED' WHERE id=?", terminal)
	must(t, err)
	h.require(t, ctx, terminal, h.write, "finish", "too late", 409)
	_, _, err = h.post(ctx, &http.Client{Transport: stopResponseLost{}}, pre, h.write, "pre", "no manifest")
	if !errors.Is(err, errTestResponseLost) {
		t.Fatal(err)
	}
	var accepted string
	must(t, db.QueryRowContext(ctx, "SELECT request_id FROM job_stops WHERE job_id=? AND scope_closed", pre).Scan(&accepted))
	if accepted != "pre" {
		t.Fatal(accepted)
	}
	api.kill(t)
	h.start(t, ctx, dir, "stop-api-restarted", true)
	f := h.require(t, ctx, pre, h.write, "pre", "no manifest", 202)
	if !f.ScopeClosed || f.Version != 1 || f.Source != "OPERATOR" || f.State != "CANCELLING" {
		t.Fatal(f)
	}
	if other := h.require(t, ctx, pre, h.write, "different", "another reason", 202); other != f {
		t.Fatal(f, other)
	}
	h.require(t, ctx, pre, h.write, "pre", "different reason", 409)
	if err = g.Initialize(ctx, pre, plan, 1); !errors.Is(err, generation.ErrStopped) {
		t.Fatal(err)
	}
	preProgress, err := aggregation.New(db).Progress(ctx, pre)
	must(t, err)
	if preProgress.GenerationComplete || !preProgress.PlanningClosed || preProgress.ManifestPublished || preProgress.Generated != 0 || !preProgress.StopSweepDone {
		t.Fatal(preProgress)
	}

	raceJob, err := g.Accept(ctx, "stage8", "parallel-stop", plan)
	must(t, err)
	var statuses [4]int
	var facts [4]jobstop.Fact
	var callErrors [4]error
	var wg sync.WaitGroup
	for i := range statuses {
		wg.Go(func() {
			statuses[i], facts[i], callErrors[i] = h.post(ctx, http.DefaultClient, raceJob, h.write, fmt.Sprint(i), fmt.Sprint(i))
		})
	}
	wg.Wait()
	for i, code := range statuses {
		must(t, callErrors[i])
		if code != 202 || facts[i] != facts[0] {
			t.Fatal(statuses, facts)
		}
	}

	c := client(t, os.Getenv("TASKMESH_GRPC_ADDR"))
	startStopController(t, ctx, dir, "stop-admission-controller")
	_, err = c.RegisterExecutor(ctx, request(plan.ExecutorID, 1))
	must(t, err)
	makeJob := func(key string) int64 {
		id, e := g.Accept(ctx, "stage8", key, plan)
		must(t, e)
		must(t, g.Initialize(ctx, id, plan, 1))
		return id
	}
	job := makeJob("partial")
	first, err := g.Claim(ctx, job, "generated-first", time.Minute)
	must(t, err)
	must(t, g.Generate(ctx, first))
	old, err := g.Claim(ctx, job, "old-worker", time.Minute)
	must(t, err)
	h.require(t, ctx, job, h.write, "partial", "generation stops", 202)
	if err = g.Generate(ctx, old); !errors.Is(err, generation.ErrStopped) {
		t.Fatal(err)
	}

	fail := makeJob("permanent")
	prior, err := g.Claim(ctx, fail, "completed", time.Minute)
	must(t, err)
	must(t, g.Generate(ctx, prior))
	bad, err := g.Claim(ctx, fail, "failed", time.Minute)
	must(t, err)
	stale := bad
	stale.Generation--
	_, err = g.FailPermanently(ctx, fail, "failed", "required batch lost", &stale)
	if !errors.Is(err, jobstop.ErrConflict) {
		t.Fatal(err)
	}
	t11, err := g.FailPermanently(ctx, fail, "failed", "required batch lost", &bad)
	must(t, err)
	if t11.State != "FAILING" || t11.Source != "PLANNER" || t11.ScopeClosed {
		t.Fatal(t11)
	}
	replayedFailure, err := g.FailPermanently(ctx, fail, "failed", "required batch lost", &bad)
	must(t, err)
	if replayedFailure != t11 {
		t.Fatal(replayedFailure, t11)
	}
	_, err = g.FailPermanently(ctx, fail, "failed", "required batch lost", &prior)
	if !errors.Is(err, jobstop.ErrConflict) {
		t.Fatal(err)
	}
	if f := h.require(t, ctx, fail, h.write, "after-failure", "cancel", 202); f != t11 {
		t.Fatal(f)
	}
	_, err = g.FailPermanently(ctx, job, "after-cancel", "failure", &old)
	must(t, err)
	beforePlanFail, err := g.Accept(ctx, "stage8", "preplan-failure", plan)
	must(t, err)
	bf, err := g.FailPermanently(ctx, beforePlanFail, "preplan", "unrecoverable plan", nil)
	must(t, err)
	if !bf.ScopeClosed || bf.State != "FAILING" {
		t.Fatal(bf)
	}

	healthy := planCommands(t, ctx, db, plan.ExecutorID, "stop-healthy-admission", 2)
	type check struct {
		Job                                      int64
		State, Batches                           string
		Units, Attempts, Stops, Disposed, Voided int
	}
	var checks []check
	for _, x := range []struct {
		id             int64
		state, batches string
		units          int
	}{
		{pre, "CANCELLED", "", 0},
		{job, "CANCELLED", "DONE,CANCELLED,CANCELLED", 1},
		{fail, "FAILED", "DONE,FAILED,ABORTED", 1},
		{beforePlanFail, "FAILED", "", 0},
		{healthy, "GENERATING", "DONE", 2},
	} {
		ch := check{Job: x.id}
		if x.id != healthy {
			wait(t, ctx, 5*time.Second, func() bool {
				var done bool
				var state string
				must(t, db.QueryRowContext(ctx, "SELECT s.sweep_done,j.status FROM job_stops s JOIN jobs j ON j.id=s.job_id WHERE s.job_id=?", x.id).Scan(&done, &state))
				return done && state == x.state
			})
		}
		must(t, db.QueryRowContext(ctx, `SELECT j.status,
 COALESCE((SELECT GROUP_CONCAT(status ORDER BY batch_no) FROM job_batches WHERE job_id=j.id),''),
 (SELECT COUNT(*) FROM execution_units WHERE job_id=j.id),
 (SELECT COUNT(*) FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=j.id),
 (SELECT COUNT(*) FROM job_stops WHERE job_id=j.id),
 (SELECT COUNT(*) FROM execution_units WHERE job_id=j.id AND status IN ('SKIPPED','CANCELLED')),
 (SELECT COUNT(*) FROM outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=j.id AND o.status='VOID')
 FROM jobs j WHERE id=?`, x.id).Scan(&ch.State, &ch.Batches, &ch.Units, &ch.Attempts, &ch.Stops, &ch.Disposed, &ch.Voided))
		if ch.State != x.state || ch.Batches != x.batches || ch.Units != x.units || ch.Attempts != x.units ||
			(x.id != healthy && (ch.Stops != 1 || ch.Disposed != x.units || ch.Voided != x.units)) || (x.id == healthy && (ch.Stops != 0 || ch.Disposed != 0 || ch.Voided != 0)) {
			t.Fatal(ch)
		}
		checks = append(checks, ch)
	}
	evidence(t, dir, "stop-admission-and-generation", map[string]any{"http_restarted": f, "race_status": statuses, "race_fact": facts[0], "before_t2": preProgress, "t11": t11, "sql": checks, "http_response_loss": "RoundTripper discarded committed response", "http_unauthenticated": 401, "http_read_only": 401, "http_default_disabled": 404, "http_terminal": 409, "http_missing_job": 404})
}

func TestJobStopRealDeliveryAndResults(t *testing.T) {
	ctx, db, dir := real(t)
	id := "stage8-stop-wire"
	controller := startStopController(t, ctx, dir, "stop-controller-original")
	c := client(t, os.Getenv("TASKMESH_GRPC_ADDR"))
	local, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, "stage8-stop-wire.sqlite"), ExecutorID: id})
	must(t, err)
	defer local.Close()
	reg := request(id, 1)
	reg.VolumeId = local.VolumeID()
	initial, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	identity := authIdentity(reg, initial)
	h := newStopHTTP(t)
	h.start(t, ctx, dir, "stop-wire-api", true)
	job := planCommands(t, ctx, db, id, "job-stop-wire", 7)
	g := generation.New(db)
	// 单独计量本组 Job，从认领样本中排除上一用例保留的正常命令。
	_, err = db.ExecContext(ctx, `UPDATE outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id
 JOIN execution_units u ON u.id=a.execution_unit_id JOIN jobs j ON j.id=u.job_id
 SET o.next_attempt_at='9999-12-31 23:59:59.999999' WHERE j.request_key='stop-healthy-admission'`)
	must(t, err)
	store := outbox.New(db)
	claims, _, err := store.ClaimBatch(ctx, "wire-primary", 6, 8*time.Second)
	must(t, err)
	if len(claims) != 6 {
		t.Fatal(len(claims))
	}
	for _, cl := range claims {
		if cl.ManifestID != job {
			t.Fatal(cl.ManifestID, job)
		}
	}
	normal := planCommands(t, ctx, db, id, "job-stop-wire-normal", 1)
	// 正常 Job 的指令由单独认领获得。目标 Job 的第七条仍保持 PENDING。
	_, err = db.ExecContext(ctx, `UPDATE outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id
 JOIN execution_units u ON u.id=a.execution_unit_id SET o.next_attempt_at='9999-12-31 23:59:59.999999' WHERE u.job_id=? AND o.status='PENDING'`, job)
	must(t, err)
	others, _, err := store.ClaimBatch(ctx, "wire-healthy", 1, 10*time.Second)
	must(t, err)
	if len(others) != 1 || others[0].ManifestID != normal {
		t.Fatal(others)
	}
	conn, err := broker.Dial(ctx, 3*time.Second)
	must(t, err)
	defer conn.CloseDeadline(time.Now().Add(time.Second))
	bch, err := conn.Channel()
	must(t, err)
	queue, err := broker.Declare(bch, id)
	must(t, err)
	pool, err := broker.NewPublishPool(ctx, broker.PoolConfig{Connections: 1, Channels: 1, Window: 8, GlobalWindow: 8, ConfirmTimeout: 5 * time.Second, IOTimeout: 3 * time.Second})
	must(t, err)
	defer pool.Close(ctx)
	wait(t, ctx, 5*time.Second, func() bool { return pool.Status().Slots[0].Ready })
	publish := func(cl outbox.Claim) <-chan broker.PublishResult {
		t.Helper()
		res, err := pool.Submit(ctx, broker.PublishRequest{MessageID: cl.MessageID, Exchange: broker.Exchange, RoutingKey: id, Body: cl.Envelope})
		must(t, err)
		return res
	}
	for _, cl := range claims[:4] {
		if result := <-publish(cl); result.Status != broker.Routed {
			t.Fatal(result)
		}
		verdict, _, e := store.SettleBatch(ctx, []outbox.Observation{{Ownership: cl.Ownership, Outcome: outbox.ObservedRouted}})
		must(t, e)
		if verdict[0].Decision != outbox.Updated {
			t.Fatal(verdict)
		}
	}
	consumer, err := executor.NewCommandConsumer(local, broker.ConsumerSession{ExecutorID: id, VolumeID: local.VolumeID(), Epoch: initial.SessionEpoch}, broker.DefaultConsumerConfig())
	must(t, err)
	receiveCtx, stopReceive := context.WithCancel(ctx)
	defer stopReceive()
	received := make(chan error, 1)
	go func() { received <- consumer.RunAuthorized(receiveCtx, ctx) }()
	seen := map[string]journal.Receipt{}
	localReceipt := func(cl outbox.Claim) *pb.CommandReceipt {
		t.Helper()
		wait(t, ctx, 5*time.Second, func() bool {
			r, e := local.Lookup(ctx, cl.MessageID)
			if e == nil {
				seen[cl.MessageID] = r
			}
			return e == nil
		})
		return wireReceipt(identity, cl, seen[cl.MessageID].Seq)
	}
	first := localReceipt(claims[0])
	before, err := prepareReport(ctx, c, identity, claims[0], first.JournalSeq)
	must(t, err)
	_, err = c.ReportExecution(ctx, before)
	must(t, err)
	second := localReceipt(claims[1])
	late, err := prepareReport(ctx, c, identity, claims[1], second.JournalSeq)
	must(t, err)
	localLate := seen[second.MessageId]
	localBody, localDigest := stageStopJournalResult(t, ctx, local, localLate, late.Report)
	third := localReceipt(claims[2])
	dec, err := c.RecordReceipt(ctx, third)
	must(t, err)
	if dec.Kind != pb.ReceiptDecision_REGISTERED {
		t.Fatal(dec)
	}
	fourth := localReceipt(claims[3])
	_, err = c.RecordReceipt(ctx, fourth)
	must(t, err)
	fault := &commandFault{Service: New(db)}
	fault.grant.Store(true)
	fc := client(t, serveFixture(t, ctx, fault))
	lostReq := &pb.AuthorizeStartRequest{Receipt: fourth, RequestId: reg.InstanceId}
	_, err = fc.AuthorizeStart(ctx, lostReq)
	expectControl(t, err, codes.DeadlineExceeded)
	var lostLaunch string
	must(t, db.QueryRowContext(ctx, "SELECT launch_id FROM execution_start_grants WHERE attempt_id=?", fourth.AttemptId).Scan(&lostLaunch))
	crossing := claims[4]
	window, err := store.SendWindows(ctx, []outbox.Ownership{crossing.Ownership})
	must(t, err)
	if window[0] <= 0 {
		t.Fatal(window)
	}
	pendingConfirm := publish(crossing)
	normalConfirm := publish(others[0])
	controller.kill(t) // 已提交授权保留，首次控制拉取发生于真实进程重启后。
	fact := h.require(t, ctx, job, h.write, "wire-stop", "operator requested stop", 202)
	if fact.Version != 1 {
		t.Fatal(fact)
	}
	blocked, err := store.SendWindows(ctx, []outbox.Ownership{crossing.Ownership, claims[5].Ownership, others[0].Ownership})
	must(t, err)
	if blocked[0] != 0 || blocked[1] != 0 || blocked[2] <= 0 {
		t.Fatal(blocked)
	}
	for _, res := range []broker.PublishResult{<-pendingConfirm, <-normalConfirm} {
		if res.Status != broker.Routed {
			t.Fatal(res)
		}
	}
	both, _, err := store.SettleBatch(ctx, []outbox.Observation{{Ownership: crossing.Ownership, Outcome: outbox.ObservedRouted}, {Ownership: others[0].Ownership, Outcome: outbox.ObservedRouted}})
	must(t, err)
	if both[0].Decision != outbox.Updated || both[1].Decision != outbox.Updated {
		t.Fatal(both)
	}
	replay, _, err := outbox.New(db).SettleBatch(ctx, []outbox.Observation{{Ownership: crossing.Ownership, Outcome: outbox.ObservedRouted}})
	must(t, err)
	if replay[0].Decision != outbox.AlreadySettled {
		t.Fatal(replay)
	}
	after := localReceipt(crossing)
	healthy := localReceipt(others[0])
	checkQueue(t, ctx, queue, 0, 0)
	stopReceive()
	must(t, <-received)
	startStopController(t, ctx, dir, "stop-controller-recovered")
	c = client(t, os.Getenv("TASKMESH_GRPC_ADDR"))
	_, err = c.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: third, RequestId: reg.InstanceId})
	if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "job stopped" {
		t.Fatal(err)
	}
	_, err = c.AuthorizeStart(ctx, lostReq)
	if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "job stopped" {
		t.Fatal(err)
	}
	obs, err := c.RecordReceipt(ctx, fourth)
	must(t, err)
	if obs.Kind != pb.ReceiptDecision_OBSERVE_ONLY || obs.HistoricalLaunchId != lostLaunch {
		t.Fatal(obs)
	}
	obs, err = c.RecordReceipt(ctx, after)
	must(t, err)
	if obs.Kind != pb.ReceiptDecision_VOID {
		t.Fatal(obs)
	}
	obs, err = c.RecordReceipt(ctx, healthy)
	must(t, err)
	if obs.Kind != pb.ReceiptDecision_REGISTERED {
		t.Fatal(obs)
	}
	_, err = c.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: healthy, RequestId: reg.InstanceId})
	must(t, err)
	_, err = c.ReportExecution(ctx, late)
	must(t, err)
	r, err := c.ReportExecution(ctx, late)
	must(t, err)
	if !r.Replayed {
		t.Fatal(r)
	}
	conflict := resubmit(t, late, func(x *pb.ExecutionReport) { x.StopReason = "different result digest" })
	_, err = c.ReportExecution(ctx, conflict)
	expectControl(t, err, codes.AlreadyExists)
	fake := resubmit(t, late, func(x *pb.ExecutionReport) {
		x.ResultBody = []byte(`{"Outcome":"NOT_RUN"}`)
		sum := sha256.Sum256(x.ResultBody)
		x.ResultSha256 = sum[:]
	})
	_, err = c.ReportExecution(ctx, fake)
	if status.Code(err) == codes.OK {
		t.Fatal("NOT_RUN accepted")
	}
	query := &pb.ExecutionControlRequest{Session: identity, Limit: 2}
	Page, err := c.GetExecutionControl(ctx, query)
	must(t, err)
	if len(Page.Intents) != 2 || Page.NextAfterAttemptId == 0 {
		t.Fatal(Page)
	}
	same, err := c.GetExecutionControl(ctx, query)
	must(t, err)
	if !proto.Equal(Page, same) {
		t.Fatal(Page, same)
	}
	query.AfterAttemptId = Page.NextAfterAttemptId
	next, err := c.GetExecutionControl(ctx, query)
	must(t, err)
	if len(next.Intents) == 0 {
		t.Fatal(next)
	}
	illegal := proto.CloneOf(query)
	illegal.Session.Credential = bytesOfInvalidCredential(reg.Credential)
	_, err = c.GetExecutionControl(ctx, illegal)
	expectControl(t, err, codes.PermissionDenied)
	offlineID := "stage8-stop-offline"
	offlineReg := request(offlineID, 1)
	offline, err := c.RegisterExecutor(ctx, offlineReg)
	must(t, err)
	offlineJob := planCommands(t, ctx, db, offlineID, "job-stop-offline", 1)
	offlineClaims, _, err := store.ClaimBatch(ctx, "offline-only", 1, time.Minute)
	must(t, err)
	if len(offlineClaims) != 1 || offlineClaims[0].ManifestID != offlineJob {
		t.Fatal(offlineClaims)
	}
	offlineReport, err := prepareReport(ctx, c, authIdentity(offlineReg, offline), offlineClaims[0], 1)
	must(t, err)
	h.require(t, ctx, offlineJob, h.write, "offline-stop", "executor offline", 202)
	// 等待真实 lease 过期，原卷接管后仅核对原 launch。另一个节点未领取控制意图。
	wait(t, ctx, 18*time.Second, func() bool {
		var live bool
		must(t, db.QueryRowContext(ctx, "SELECT lease_until>UTC_TIMESTAMP(6) FROM executor_nodes WHERE id=?", id).Scan(&live))
		return !live
	})
	restart := request(id, 2)
	restart.VolumeId = local.VolumeID()
	current, err := c.RegisterExecutor(ctx, restart)
	must(t, err)
	newID := authIdentity(restart, current)
	if current.SessionEpoch != initial.SessionEpoch+1 {
		t.Fatal(current)
	}
	historical := proto.CloneOf(fourth)
	historical.Session = newID
	decision, err := c.ReconcileExecution(ctx, historical)
	must(t, err)
	if decision.Kind != pb.ReceiptDecision_OBSERVE_ONLY || decision.HistoricalLaunchId != lostLaunch {
		t.Fatal(decision)
	}
	cc := executor.NewCommandControl(ctx, c, local, newID)
	must(t, cc.RegisterReceipt(ctx, seen[fourth.MessageId]))
	uncertain, err := local.Lookup(ctx, fourth.MessageId)
	must(t, err)
	historicalAck, err := local.HistoricalAck(ctx, fourth.MessageId)
	must(t, err)
	if uncertain.State != "UNCERTAIN" || !historicalAck {
		t.Fatal(uncertain.State, historicalAck)
	}
	localLate, err = local.Lookup(ctx, second.MessageId)
	must(t, err)
	must(t, cc.RegisterReceipt(ctx, localLate))
	launch, instance, _, _, body, digest, err := local.ReportEvidence(ctx, localLate.Seq)
	must(t, err)
	if launch != late.Report.LaunchId || instance != reg.InstanceId || !bytes.Equal(body, localBody) || !bytes.Equal(digest, localDigest) {
		t.Fatal("historical result altered", launch, instance)
	}
	_, err = c.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: historical, RequestId: reg.InstanceId})
	expectControl(t, err, codes.FailedPrecondition)
	_, err = c.GetExecutionControl(ctx, &pb.ExecutionControlRequest{Session: identity})
	expectControl(t, err, codes.FailedPrecondition)
	historicalLate := proto.CloneOf(late)
	historicalLate.Session = newID
	r, err = c.ReportExecution(ctx, historicalLate)
	must(t, err)
	if !r.Replayed {
		t.Fatal(r)
	}
	must(t, local.ConfirmReport(ctx, localLate.Seq, late.Report.LaunchId, localDigest, r.ReportSha256, time.Now().UnixMicro()))
	confirmed, err := local.Lookup(ctx, second.MessageId)
	must(t, err)
	if confirmed.State != "DONE" {
		t.Fatal(confirmed.State)
	}
	pull, err := c.GetExecutionControl(ctx, &pb.ExecutionControlRequest{Session: newID})
	must(t, err)
	found := false
	for _, it := range pull.Intents {
		if it.JobId != job || it.StopRequestId != fact.RequestID || it.StopVersion != fact.Version || it.OriginalInstanceId != reg.InstanceId || it.OriginalEpoch != initial.SessionEpoch {
			t.Fatal(it)
		}
		if it.AttemptId == fourth.AttemptId && it.HistoricalLaunchId == lostLaunch {
			found = true
		}
	}
	if !found {
		t.Fatal(pull)
	}
	p, err := aggregation.New(db).Progress(ctx, job)
	must(t, err)
	if !p.StopSweepDone || p.Status != "CANCELLING" || p.ExecutionSettled || p.SafetyPending != 3 || p.SettledResults != 2 || p.NotRun != 4 || p.StopGrantsToReconcile != 3 {
		t.Fatal(p)
	}
	var progress aggregation.Progress
	read, err := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("http://%s/v1/jobs/%d/progress", h.address, job), nil)
	must(t, err)
	read.Header.Set("Authorization", "Bearer "+h.read)
	resp, err := http.DefaultClient.Do(read)
	must(t, err)
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	must(t, json.NewDecoder(resp.Body).Decode(&progress))
	if !reflect.DeepEqual(p, progress) {
		t.Fatal(p, progress)
	}
	audit := stopSQLAudit(t, ctx, db, job)
	if len(audit) != 7 {
		t.Fatal(audit)
	}
	publications, voids, grants, reports := 0, 0, 0, 0
	for _, row := range audit {
		if row.Outbox == "PUBLISHED" {
			publications++
		}
		if row.Outbox == "VOID" {
			voids++
		}
		if row.Launch != "" {
			grants++
		}
		if row.ResultDigest != "" {
			reports++
		}
		if row.Epoch != initial.SessionEpoch {
			t.Fatal(row)
		}
	}
	if publications != 5 || voids != 2 || grants != 3 || reports != 2 {
		t.Fatal(audit)
	}
	var offlineGrant string
	must(t, db.QueryRowContext(ctx, "SELECT launch_id FROM execution_start_grants WHERE attempt_id=?", offlineReport.Report.AttemptId).Scan(&offlineGrant))
	if offlineGrant != offlineReport.Report.LaunchId {
		t.Fatal(offlineGrant)
	}
	if again, err := g.CheckComplete(ctx, job); err != nil || again != generation.Complete {
		t.Fatal(again, err)
	}
	evidence(t, dir, "stop-wire-and-history", map[string]any{
		"progress": p, "mysql": audit, "rpc_page_original": Page, "rpc_page_more": next, "rpc_after_takeover": pull,
		"confirm_decisions": both, "historical_dispatcher_replay": replay, "sqlite_receipts": seen, "sqlite_history": map[string]any{"historical_state": uncertain.State, "historical_ack": historicalAck, "lost_launch": lostLaunch, "report_state": confirmed.State, "report_launch": launch, "original_instance": instance, "result_sha256": fmt.Sprintf("%x", digest), "fixture_controlled_result": true}, "rabbit_ready": 0, "rabbit_unacked": 0,
		"offline_job": offlineJob, "offline_launch": offlineGrant, "normal_job": normal, "lost_grant": "gRPC fixture suppressed committed response",
	})
}

// 写入测试夹具的本地执行事实，校验现有 Journal 核对与回执路径。
func stageStopJournalResult(t *testing.T, ctx context.Context, local *journal.Receiver, x journal.Receipt, report *pb.ExecutionReport) ([]byte, []byte) {
	t.Helper()
	must(t, local.ApplyControl(ctx, x, "REGISTERED", false, "", ""))
	registered, err := local.Lookup(ctx, x.Envelope.MessageID)
	must(t, err)
	must(t, local.ApplyControl(ctx, registered, "AUTHORIZED", false, fmt.Sprintf("%032x", x.Envelope.AttemptID), report.LaunchId))
	must(t, local.BeginExecution(ctx, x.Seq, report.LaunchId, report.OriginalInstanceId, "fixture-no-process", report.StartedUs-1, 5000, 1000))
	must(t, local.ExecutionStarted(ctx, x.Seq, report.LaunchId, 42, report.StartedUs))
	var result journal.ExecutionResult
	must(t, json.Unmarshal(report.ResultBody, &result))
	must(t, local.FinishExecution(ctx, x.Seq, report.LaunchId, result))
	_, body, digest, err := local.ExecutionEvidence(ctx, x.Seq)
	must(t, err)
	if !bytes.Equal(body, report.ResultBody) || !bytes.Equal(digest, report.ResultSha256) {
		t.Fatal("local evidence differs from accepted report")
	}
	return body, digest
}

func bytesOfInvalidCredential(good []byte) []byte {
	bad := append([]byte(nil), good...)
	bad[0] ^= 1
	return bad
}

type stopAuditRow struct {
	Unit, Attempt, Current, Epoch                                      int64
	UnitStatus, AttemptStatus, MessageID, Outbox, Launch, ResultDigest string
}

func stopSQLAudit(t *testing.T, ctx context.Context, db *sql.DB, job int64) []stopAuditRow {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SELECT u.id,a.id,u.current_attempt_id,a.executor_session_epoch,u.status,a.status,o.message_id,o.status,
 COALESCE(g.launch_id,''),COALESCE(HEX(r.digest),'') FROM execution_units u
 JOIN execution_attempts a ON u.id=a.execution_unit_id JOIN outbox_events o ON o.attempt_id=a.id
 LEFT JOIN execution_start_grants g ON g.attempt_id=a.id LEFT JOIN execution_reports r ON r.attempt_id=a.id AND r.report_seq=1
 WHERE u.job_id=? ORDER BY u.plan_key`, job)
	must(t, err)
	defer rows.Close()
	var audit []stopAuditRow
	for rows.Next() {
		var r stopAuditRow
		must(t, rows.Scan(&r.Unit, &r.Attempt, &r.Current, &r.Epoch, &r.UnitStatus, &r.AttemptStatus, &r.MessageID, &r.Outbox, &r.Launch, &r.ResultDigest))
		if r.Current != r.Attempt {
			t.Fatal(r)
		}
		audit = append(audit, r)
	}
	must(t, rows.Err())
	return audit
}
