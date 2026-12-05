package session

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/executor"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type loseReport struct {
	*Service
	drop atomic.Bool
}

func (s *loseReport) ReportExecution(ctx context.Context, r *pb.ReportExecutionRequest) (*pb.ReportExecutionReceipt, error) {
	v, err := s.Service.ReportExecution(ctx, r)
	if err == nil && s.drop.CompareAndSwap(true, false) {
		return nil, status.Error(codes.DeadlineExceeded, "fixture suppressed committed reply")
	}
	return v, err
}

func prepareReport(ctx context.Context, c pb.ExecutorControlClient, id *pb.SessionIdentity, claim outbox.Claim, seq int64) (*pb.ReportExecutionRequest, error) {
	r := wireReceipt(id, claim, seq)
	accepted, err := c.RecordReceipt(ctx, r)
	if err != nil {
		return nil, err
	}
	if accepted.GetKind() != pb.ReceiptDecision_REGISTERED {
		return nil, fmt.Errorf("not registered: %v", accepted)
	}
	grant, err := c.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: r, RequestId: fmt.Sprintf("%032x", claim.AttemptID)})
	if err != nil {
		return nil, err
	}
	now := time.Now().UnixMicro()
	body, err := json.Marshal(result.ExecutionResult{Outcome: "SUCCESS", ExitCode: 0, EndedUS: now, Stdout: "stdout.log", Stderr: "stderr.log", GroupStopped: true})
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(body)
	report := &pb.ExecutionReport{ProtocolVersion: 1, JobId: claim.ManifestID, ExecutionUnitId: claim.UnitID, AttemptId: claim.AttemptID,
		ReportSeq: 1, FinalSeq: 1, MessageId: claim.MessageID, ExecutorId: id.ExecutorId, VolumeId: id.VolumeId, OriginalEpoch: id.SessionEpoch,
		LaunchId: grant.LaunchId, OriginalInstanceId: id.InstanceId, CommandSha256: r.BodySha256, ResultBody: body, ResultSha256: digest[:], StartedUs: now - 1000}
	sum, err := result.Digest(report)
	return &pb.ReportExecutionRequest{Session: id, Report: report, ReportSha256: sum[:]}, err
}

func resubmit(t *testing.T, r *pb.ReportExecutionRequest, edit func(*pb.ExecutionReport)) *pb.ReportExecutionRequest {
	t.Helper()
	x := proto.CloneOf(r)
	edit(x.Report)
	sum, err := result.Digest(x.Report)
	must(t, err)
	x.ReportSha256 = sum[:]
	return x
}

func TestResultRealSettlement(t *testing.T) {
	ctx, db, dir := real(t)
	fault := &loseReport{Service: New(db)}
	conn := client(t, serveFixture(t, ctx, fault))
	reg := request("stage7-result", 1)
	local, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, "stage7-result.sqlite"), ExecutorID: reg.ExecutorId})
	must(t, err)
	defer local.Close()
	reg.VolumeId = local.VolumeID()
	active, err := conn.RegisterExecutor(ctx, reg)
	must(t, err)
	identity := authIdentity(reg, active)
	job := planCommands(t, ctx, db, identity.ExecutorId, "results", 6)
	store := outbox.New(db)
	claims, _, err := store.ClaimBatch(ctx, "stage7", 6, time.Minute)
	must(t, err)
	if len(claims) != 6 {
		t.Fatal(len(claims))
	}
	requests := make([]*pb.ReportExecutionRequest, 5)
	for i := range requests {
		_, err = local.Receive(ctx, identity.SessionEpoch, journal.Input{MessageID: claims[i].MessageID, Body: claims[i].Envelope})
		must(t, err)
		requests[i], err = prepareReport(ctx, conn, identity, claims[i], int64(i+1))
		must(t, err)
	}
	first := requests[0]
	x := proto.CloneOf(first)
	x.ReportSha256[0] ^= 1
	_, err = conn.ReportExecution(ctx, x)
	expectControl(t, err, codes.InvalidArgument)
	for _, v := range []struct {
		mutate func(*pb.ExecutionReport)
		code   codes.Code
	}{
		{func(x *pb.ExecutionReport) { x.JobId += 100000 }, codes.NotFound},
		{func(x *pb.ExecutionReport) { x.ExecutionUnitId += 100000 }, codes.NotFound},
		{func(x *pb.ExecutionReport) { x.LaunchId = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }, codes.PermissionDenied},
		{func(x *pb.ExecutionReport) { x.VolumeId = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }, codes.PermissionDenied},
		{func(x *pb.ExecutionReport) { x.ExecutorId = "other" }, codes.PermissionDenied},
		{func(x *pb.ExecutionReport) {
			x.AttemptId = claims[5].AttemptID
			x.ExecutionUnitId = claims[5].UnitID
			x.MessageId = claims[5].MessageID
		}, codes.FailedPrecondition},
		{func(x *pb.ExecutionReport) { x.FinalSeq = 2 }, codes.FailedPrecondition},
	} {
		_, err = conn.ReportExecution(ctx, resubmit(t, first, v.mutate))
		expectControl(t, err, v.code)
	}
	for _, outcome := range []string{"NOT_RUN", "UNCERTAIN"} {
		invalid := resubmit(t, first, func(x *pb.ExecutionReport) {
			x.ResultBody, _ = json.Marshal(result.ExecutionResult{Outcome: outcome, ExitCode: -1, EndedUS: time.Now().UnixMicro()})
			hash := sha256.Sum256(x.ResultBody)
			x.ResultSha256 = hash[:]
		})
		_, err = conn.ReportExecution(ctx, invalid)
		expectControl(t, err, codes.InvalidArgument)
	}
	fault.drop.Store(true)
	_, err = conn.ReportExecution(ctx, first)
	expectControl(t, err, codes.DeadlineExceeded)
	var accepted []byte
	must(t, db.QueryRowContext(ctx, "SELECT digest FROM execution_reports WHERE attempt_id=?", first.Report.AttemptId).Scan(&accepted))
	if string(accepted) != string(first.ReportSha256) {
		t.Fatal("commit proof mismatch")
	}
	replay, err := conn.ReportExecution(ctx, first)
	must(t, err)
	if !replay.Replayed {
		t.Fatal(replay)
	}
	var wg sync.WaitGroup
	var replays atomic.Int32
	var replayCalls fleetSamples
	for range 4 {
		wg.Go(func() {
			err := mixedTry(ctx, &replayCalls, func(call context.Context) error {
				p, err := conn.ReportExecution(call, first)
				if err == nil && p.Replayed {
					replays.Add(1)
				}
				return err
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if replays.Load() != 4 {
		t.Fatal(replays.Load())
	}
	conflict := resubmit(t, first, func(x *pb.ExecutionReport) { x.StartedUs-- })
	_, err = conn.ReportExecution(ctx, conflict)
	expectControl(t, err, codes.AlreadyExists)
	verdict, _, err := store.SettleBatch(ctx, []outbox.Observation{{Ownership: claims[0].Ownership, Outcome: outbox.ObservedRouted}})
	must(t, err)
	if verdict[0].Decision != outbox.Updated {
		t.Fatal(verdict)
	}

	// 真实数据库 CHECK 约束让结果 INSERT 之后的 Attempt UPDATE 失败。
	rollbackID := requests[1].Report.AttemptId
	_, err = db.ExecContext(ctx, "UPDATE execution_attempts SET attempt_no=99 WHERE id=?", rollbackID)
	must(t, err)
	_, err = db.ExecContext(ctx, `ALTER TABLE execution_attempts ADD CONSTRAINT fixture_t8_rollback CHECK(attempt_no<>99 OR status<>'FINISHED')`)
	must(t, err)
	_, err = conn.ReportExecution(ctx, requests[1])
	expectControl(t, err, codes.Unavailable)
	var reportCount int
	var attemptState string
	must(t, db.QueryRowContext(ctx, `SELECT a.status,(SELECT count(*) FROM execution_reports r WHERE r.attempt_id=a.id)
 FROM execution_attempts a WHERE a.id=?`, rollbackID).Scan(&attemptState, &reportCount))
	if reportCount != 0 || attemptState != "AUTHORIZED" {
		t.Fatal(reportCount, attemptState)
	}
	_, err = db.ExecContext(ctx, "ALTER TABLE execution_attempts DROP CHECK fixture_t8_rollback")
	must(t, err)
	_, err = conn.ReportExecution(ctx, requests[1])
	must(t, err)

	// 同一 Job 的停止事实与迟到结算互斥，但已授权事实可接收。
	tx, err := db.BeginTx(ctx, nil)
	must(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "UPDATE jobs SET status='CANCELLING',stop_reason='fixture stop' WHERE id=?", job)
	must(t, err)
	cancelled := resubmit(t, requests[2], func(x *pb.ExecutionReport) {
		x.ResultBody, _ = json.Marshal(result.ExecutionResult{Outcome: "CANCELLED", ExitCode: -1, EndedUS: x.StartedUs + 1000, GroupStopped: true})
		sum := sha256.Sum256(x.ResultBody)
		x.ResultSha256 = sum[:]
		x.StopReason = "CANCELLED"
	})
	completed := make(chan error, 1)
	go func() { _, err := conn.ReportExecution(ctx, cancelled); completed <- err }()
	select {
	case err := <-completed:
		t.Fatalf("result bypassed Job lock: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	must(t, tx.Commit())
	must(t, <-completed)
	must(t, db.QueryRowContext(ctx, "SELECT status FROM execution_attempts WHERE id=?", cancelled.Report.AttemptId).Scan(&attemptState))
	if attemptState != "CANCELLED" {
		t.Fatal(attemptState)
	}

	// 用测试夹具建立一个替代 Attempt，不冒充正式重派。
	old := requests[3]
	res, err := db.ExecContext(ctx, `INSERT INTO execution_attempts(execution_unit_id,attempt_no,executor_id,executor_session_epoch,status)
 VALUES (?,2,?,1,'ASSIGNED')`, old.Report.ExecutionUnitId, reg.ExecutorId)
	must(t, err)
	replacement, err := res.LastInsertId()
	must(t, err)
	_, err = db.ExecContext(ctx, "UPDATE execution_units SET current_attempt_id=? WHERE id=?", replacement, old.Report.ExecutionUnitId)
	must(t, err)
	_, err = db.ExecContext(ctx, "UPDATE executor_nodes SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", reg.ExecutorId)
	must(t, err)
	_, err = conn.ReportExecution(ctx, old)
	expectControl(t, err, codes.FailedPrecondition)
	next := request(reg.ExecutorId, 2)
	next.VolumeId = reg.VolumeId
	epoch2, err := conn.RegisterExecutor(ctx, next)
	must(t, err)
	if epoch2.SessionEpoch != 2 {
		t.Fatal(epoch2)
	}
	id2 := authIdentity(next, epoch2)
	newServer := spawn(t, ctx, dir, "stage7-restarted-controller", "controller")
	newServer.ready(t, ctx, `"msg":"service_started"`)
	live := client(t, os.Getenv("TASKMESH_CONTROLLER_TARGET"))
	old.Session = id2
	_, err = live.ReportExecution(ctx, old)
	must(t, err)
	first.Session = id2
	replay, err = live.ReportExecution(ctx, first)
	must(t, err)
	if !replay.Replayed {
		t.Fatal(replay)
	}
	var current int64
	var unitState, jobState string
	must(t, db.QueryRowContext(ctx, `SELECT u.current_attempt_id,u.status,j.status FROM execution_units u JOIN jobs j ON j.id=u.job_id WHERE u.id=?`, old.Report.ExecutionUnitId).Scan(&current, &unitState, &jobState))
	if current != replacement || unitState != "DISPATCHED" || jobState != "CANCELLING" {
		t.Fatal(current, replacement, unitState, jobState)
	}
	// 使用原 Journal 依据 Stage6 持久 API 写入模拟结果，再通过同一正式客户端适配器补报。
	fifth := requests[4].Report
	localReceipt, err := local.Lookup(ctx, fifth.MessageId)
	must(t, err)
	must(t, local.ApplyControl(ctx, localReceipt, "REGISTERED", false, "", ""))
	localReceipt.State = "REGISTERED"
	must(t, local.ApplyControl(ctx, localReceipt, "AUTHORIZED", false, "fixture", fifth.LaunchId))
	must(t, local.BeginExecution(ctx, localReceipt.Seq, fifth.LaunchId, fifth.OriginalInstanceId, "fixture", fifth.StartedUs-1, 1000, 4000))
	must(t, local.ExecutionStarted(ctx, localReceipt.Seq, fifth.LaunchId, 123, fifth.StartedUs))
	var body journal.ExecutionResult
	must(t, json.Unmarshal(fifth.ResultBody, &body))
	must(t, local.FinishExecution(ctx, localReceipt.Seq, fifth.LaunchId, body))
	localReceipt, err = local.Lookup(ctx, fifth.MessageId)
	must(t, err)
	manager := executor.NewCommandControl(ctx, live, local, id2)
	durable, err := manager.ReportResult(ctx, localReceipt)
	must(t, err)
	if durable.Replayed {
		t.Fatal(durable)
	}
	newServer.kill(t)
	restarted := spawn(t, ctx, dir, "stage7-controller-replay", "controller")
	restarted.ready(t, ctx, `"msg":"service_started"`)
	manager = executor.NewCommandControl(ctx, client(t, os.Getenv("TASKMESH_CONTROLLER_TARGET")), local, id2)
	replayed, err := manager.ReportResult(ctx, localReceipt)
	must(t, err)
	if !replayed.Replayed || string(replayed.ReportSha256) != string(durable.ReportSha256) {
		t.Fatal(replayed)
	}
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_reports r JOIN execution_attempts a ON a.id=r.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?`, job).Scan(&reportCount))
	if reportCount != 5 {
		t.Fatal(reportCount)
	}
	evidence(t, dir, "stage7-correctness", map[string]any{"unique": reportCount, "replays": replays.Load(), "historical_epoch": epoch2.SessionEpoch,
		"old_attempt": old.Report.AttemptId, "current_attempt": current, "old_unit_status_unchanged": unitState, "job_stop_preserved": jobState,
		"after_commit_response": "suppressed by service fixture", "rollback": "verified by independent SQL", "formal_controller_pid": newServer.cmd.Process.Pid, "restarted_pid": restarted.cmd.Process.Pid, "journal_adapter_replay": true})
}

func TestResultRealStartRace(t *testing.T) {
	ctx, db, dir := real(t)
	service := client(t, serveFixture(t, ctx, New(db)))
	reg := request("stage7-t7-t8-race", 1)
	s, err := service.RegisterExecutor(ctx, reg)
	must(t, err)
	identity := authIdentity(reg, s)
	planCommands(t, ctx, db, reg.ExecutorId, "stage7-race", 2)
	claims, _, err := outbox.New(db).ClaimBatch(ctx, "stage7-race", 2, time.Minute)
	must(t, err)
	if len(claims) != 2 {
		t.Fatal(len(claims))
	}
	for i, x := range claims {
		report, err := prepareReport(ctx, service, identity, x, int64(i+1))
		must(t, err)
		req := &pb.AuthorizeStartRequest{Receipt: wireReceipt(identity, x, int64(i+1)), RequestId: fmt.Sprintf("%032x", x.AttemptID)}
		lock, err := db.BeginTx(ctx, nil)
		must(t, err)
		defer lock.Rollback()
		var unit int64
		must(t, lock.QueryRowContext(ctx, "SELECT id FROM execution_units WHERE id=? FOR UPDATE", x.UnitID).Scan(&unit))
		startCh, endCh := make(chan error, 1), make(chan error, 1)
		startCall := func() {
			got, e := service.AuthorizeStart(ctx, req)
			if e == nil && got.LaunchId != report.Report.LaunchId {
				e = fmt.Errorf("launch identity changed")
			}
			startCh <- e
		}
		endCall := func() { _, e := service.ReportExecution(ctx, report); endCh <- e }
		waitBlocked := func() {
			t.Helper()
			select {
			case e := <-startCh:
				t.Fatalf("T7 bypassed Unit lock: %v", e)
			case e := <-endCh:
				t.Fatalf("T8 bypassed Unit lock: %v", e)
			case <-time.After(175 * time.Millisecond):
			}
		}
		if i == 0 {
			go startCall()
			waitBlocked()
			go endCall()
		} else {
			go endCall()
			waitBlocked()
			go startCall()
		}
		waitBlocked()
		must(t, lock.Commit())
		must(t, <-endCh)
		startErr := <-startCh
		if i == 0 {
			must(t, startErr)
		} else {
			expectControl(t, startErr, codes.FailedPrecondition)
		}
		_, err = service.AuthorizeStart(ctx, req)
		expectControl(t, err, codes.FailedPrecondition)
	}
	evidence(t, dir, "t7-t8-race", map[string]any{"t7_first": "same launch returned before settlement", "t8_first": "settled then T7 rejected", "blocked_rpcs_per_case": 2})
}
