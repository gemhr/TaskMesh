package session

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func safetyFact(r *pb.ExecutionReport) result.SafetyEvidence {
	return result.SafetyEvidence{
		Version: 1, Kind: result.LinuxGroupExited, Scope: "MANAGED_LINUX_PROCESS_GROUP", GateClosed: true,
		JobID: r.JobId, UnitID: r.ExecutionUnitId, AttemptID: r.AttemptId, ExecutorID: r.ExecutorId, VolumeID: r.VolumeId,
		OriginalEpoch: r.OriginalEpoch, OriginalInstance: r.OriginalInstanceId, LaunchID: r.LaunchId,
		Observation: &result.ProcessObservation{PID: 123, RootExited: true, RootReaped: true, GroupGone: true, ObservedUS: r.StartedUs + 5000},
	}
}

func safetyRequest(t *testing.T, identity *pb.SessionIdentity, e result.SafetyEvidence) *pb.StopEvidenceRequest {
	t.Helper()
	body, err := json.Marshal(e)
	must(t, err)
	digest := sha256.Sum256(body)
	return &pb.StopEvidenceRequest{Session: identity, EvidenceId: e.ID(), Body: body, Sha256: digest[:]}
}

func TestExecutionT10RealMatrix(t *testing.T) {
	ctx, db, dir := real(t)
	c := client(t, serveFixture(t, ctx, New(db)))
	reg := request("wp3-t10", 1)
	s, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	identity := authIdentity(reg, s)
	store := outbox.New(db)
	stops := jobstop.New(db)
	done := make(chan struct{})
	sweepCtx, stopSweep := context.WithCancel(ctx)
	go func() { defer close(done); stops.RunSweep(sweepCtx, slog.New(slog.NewTextHandler(io.Discard, nil))) }()
	defer func() { stopSweep(); <-done }()
	var seq int64
	makeCase := func(key string) (int64, *pb.ReportExecutionRequest, outbox.Claim) {
		t.Helper()
		job := planCommands(t, ctx, db, reg.ExecutorId, "wp3-"+key, 1)
		claims, _, e := store.ClaimBatch(ctx, "wp3-"+key, 1, time.Minute)
		must(t, e)
		if len(claims) != 1 || claims[0].ManifestID != job {
			t.Fatal(claims)
		}
		seq++
		report, e := prepareReport(ctx, c, identity, claims[0], seq)
		must(t, e)
		_, _, e = store.SettleBatch(ctx, []outbox.Observation{{Ownership: claims[0].Ownership, Outcome: outbox.ObservedRouted}})
		must(t, e)
		return job, report, claims[0]
	}
	final := func(job int64, want string) {
		t.Helper()
		wait(t, ctx, 5*time.Second, func() bool {
			must(t, aggregation.FinalizeJob(ctx, db, job))
			var state string
			must(t, db.QueryRowContext(ctx, "SELECT status FROM jobs WHERE id=?", job).Scan(&state))
			return state == want
		})
	}
	job1, r1, cl1 := makeCase("first-safety")
	e1 := safetyFact(r1.Report)
	w1 := safetyRequest(t, identity, e1)
	got, err := c.ReportStopEvidence(ctx, w1)
	must(t, err)
	if got.Decision != result.Safe || got.Replayed {
		t.Fatal(got)
	}
	must(t, aggregation.FinalizeJob(ctx, db, job1))
	var state string
	must(t, db.QueryRowContext(ctx, "SELECT status FROM jobs WHERE id=?", job1).Scan(&state))
	if state == "COMPLETED" {
		t.Fatal("missing T8 ignored")
	}
	_, err = c.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: wireReceipt(identity, cl1, 1), RequestId: fmt.Sprintf("%032x", cl1.AttemptID)})
	expectControl(t, err, codes.FailedPrecondition)
	_, err = c.ReportExecution(ctx, r1)
	must(t, err)
	final(job1, "COMPLETED")
	replay, err := c.ReportStopEvidence(ctx, w1)
	must(t, err)
	if !replay.Replayed {
		t.Fatal(replay)
	}
	wrong := e1
	o := *e1.Observation
	o.PID++
	wrong.Observation = &o
	_, err = c.ReportStopEvidence(ctx, safetyRequest(t, identity, wrong))
	expectControl(t, err, codes.AlreadyExists)

	job2, r2, _ := makeCase("never")
	stop, err := stops.Cancel(ctx, job2, "stop", "never started")
	must(t, err)
	e2 := safetyFact(r2.Report)
	e2.Kind, e2.Scope, e2.Stop, e2.Observation = result.NeverStarted, "LOCAL_LAUNCH_GATE", &result.SafetyStop{
		RequestID: stop.RequestID, Source: stop.Source, Version: stop.Version}, nil
	for _, which := range []string{"launch", "instance", "volume"} {
		bad := e2
		switch which {
		case "launch":
			bad.LaunchID = request("bad", 1).InstanceId
		case "instance":
			bad.OriginalInstance = request("bad", 2).InstanceId
		case "volume":
			bad.VolumeID = request("bad", 3).VolumeId
		}
		_, err = c.ReportStopEvidence(ctx, safetyRequest(t, identity, bad))
		expectControl(t, err, codes.PermissionDenied)
	}
	w2 := safetyRequest(t, identity, e2)
	_, err = c.ReportStopEvidence(ctx, w2)
	must(t, err)
	_, err = c.ReportExecution(ctx, r2)
	expectControl(t, err, codes.FailedPrecondition)
	final(job2, "CANCELLED")

	job3, r3, _ := makeCase("overlap")
	var wg sync.WaitGroup
	results := make(chan error, 3)
	receipts := make(chan *pb.StopEvidenceReceipt, 2)
	w3 := safetyRequest(t, identity, safetyFact(r3.Report))
	wg.Go(func() { _, e := c.ReportExecution(ctx, r3); results <- e })
	for range 2 {
		wg.Go(func() {
			ack, e := c.ReportStopEvidence(ctx, w3)
			receipts <- ack
			results <- e
		})
	}
	wg.Wait()
	for range 3 {
		must(t, <-results)
	}
	one, two := <-receipts, <-receipts
	if one.Replayed == two.Replayed || one.Decision != result.Safe || two.Decision != result.Safe {
		t.Fatal(one, two)
	}
	final(job3, "COMPLETED")

	racingJob, racingReport, _ := makeCase("finalize-stop-race")
	_, err = c.ReportExecution(ctx, racingReport)
	must(t, err)
	_, err = c.ReportStopEvidence(ctx, safetyRequest(t, identity, safetyFact(racingReport.Report)))
	must(t, err)
	ready := make(chan struct{})
	finalErr, stopErr := make(chan error, 1), make(chan error, 1)
	wg.Go(func() {
		<-ready
		finalErr <- aggregation.FinalizeJob(ctx, db, racingJob)
	})
	wg.Go(func() {
		<-ready
		_, e := stops.Cancel(ctx, racingJob, "finalize-stop", "concurrent stop")
		stopErr <- e
	})
	close(ready)
	wg.Wait()
	must(t, <-finalErr)
	raceWant := "CANCELLED"
	if e := <-stopErr; errors.Is(e, jobstop.ErrConflict) {
		raceWant = "COMPLETED"
	} else {
		must(t, e)
	}
	final(racingJob, raceWant)
	var stopFacts int
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM job_stops WHERE job_id=?", racingJob).Scan(&stopFacts))
	if (stopFacts == 0) != (raceWant == "COMPLETED") {
		t.Fatal(raceWant, stopFacts)
	}

	startFailure, preliminary, _ := makeCase("failed-before-start")
	unstarted := safetyFact(preliminary.Report)
	unstarted.Kind, unstarted.Scope, unstarted.Observation = result.NeverStarted, "LOCAL_LAUNCH_GATE", nil
	_, err = c.ReportStopEvidence(ctx, safetyRequest(t, identity, unstarted))
	must(t, err)
	_, err = c.ReportExecution(ctx, preliminary)
	expectControl(t, err, codes.FailedPrecondition)
	t8StartFailure := resubmit(t, preliminary, func(x *pb.ExecutionReport) {
		x.StartedUs = 0
		body, e := json.Marshal(result.ExecutionResult{Outcome: "START_FAILED", ExitCode: -1, GroupStopped: true, EndedUS: time.Now().UnixMicro()})
		must(t, e)
		checksum := sha256.Sum256(body)
		x.ResultBody, x.ResultSha256 = body, checksum[:]
	})
	_, err = c.ReportExecution(ctx, t8StartFailure)
	must(t, err)
	final(startFailure, "FAILED")

	history, old, cl := makeCase("noncurrent-history")
	newer := wp3HistoricalReplacement(t, ctx, db, cl, old)
	currentT10 := safetyRequest(t, identity, safetyFact(newer.Report))
	_, err = c.ReportExecution(ctx, newer)
	must(t, err)
	_, err = c.ReportStopEvidence(ctx, currentT10)
	must(t, err)
	waiting, err := aggregation.New(db).Progress(ctx, history)
	must(t, err)
	if waiting.HistoricalRisk != 1 || waiting.ExecutionSettled {
		t.Fatal(waiting)
	}
	oldProof := safetyRequest(t, identity, safetyFact(old.Report))
	_, err = c.ReportStopEvidence(ctx, oldProof)
	must(t, err)
	final(history, "COMPLETED")
	_, err = c.ReportExecution(ctx, old)
	must(t, err)
	var preserve int64
	must(t, db.QueryRowContext(ctx, "SELECT current_attempt_id FROM execution_units WHERE id=?", newer.Report.ExecutionUnitId).Scan(&preserve))
	if preserve != newer.Report.AttemptId {
		t.Fatal(preserve)
	}

	job4, r4, _ := makeCase("history-resource")
	_, err = c.ReportExecution(ctx, r4)
	must(t, err)
	f, err := stops.Cancel(ctx, job4, "resource-stop", "resource scope")
	must(t, err)
	e4 := safetyFact(r4.Report)
	bad := e4
	bad.Kind, bad.Scope, bad.Observation, bad.Stop = result.NeverStarted, "LOCAL_LAUNCH_GATE", nil, &result.SafetyStop{RequestID: f.RequestID, Version: f.Version, Source: f.Source}
	_, err = c.ReportStopEvidence(ctx, safetyRequest(t, identity, bad))
	expectControl(t, err, codes.FailedPrecondition)
	fixture, err := db.ExecContext(ctx, "INSERT INTO environment_runs(job_id,batch_no,environment_plan_key,first_plan_key,version_count,resource_type,capability,source) SELECT job_id,batch_no,plan_key,plan_key,1,'test','test','CI' FROM execution_units WHERE id=?", e4.UnitID)
	must(t, err)
	environment, err := fixture.LastInsertId()
	must(t, err)
	_, err = db.ExecContext(ctx, "UPDATE execution_units SET kind='VERSION', environment_run_id=?, version_ordinal=0 WHERE id=?", environment, e4.UnitID)
	must(t, err)
	takeover := request(reg.ExecutorId, 2)
	takeover.VolumeId = reg.VolumeId
	_, err = db.ExecContext(ctx, "UPDATE executor_nodes SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", reg.ExecutorId)
	must(t, err)
	s2, err := c.RegisterExecutor(ctx, takeover)
	must(t, err)
	after := authIdentity(takeover, s2)
	ack, err := c.ReportStopEvidence(ctx, safetyRequest(t, after, e4))
	must(t, err)
	if ack.Decision != result.ResourcePending || s2.SessionEpoch != 2 {
		t.Fatal(ack, s2)
	}
	_, err = c.ReportStopEvidence(ctx, safetyRequest(t, identity, e4))
	expectControl(t, err, codes.FailedPrecondition)
	must(t, aggregation.FinalizeJob(ctx, db, job4))
	p, err := aggregation.New(db).Progress(ctx, job4)
	must(t, err)
	if p.SafetyReceived != 1 || p.SafetyDecided != 0 || p.ExecutionSettled || p.Status != "CANCELLING" {
		t.Fatal(p)
	}
	verifySafetyFacts(t, ctx, db, []*pb.StopEvidenceRequest{w1, w2, w3, safetyRequest(t, after, e4)})
	late := proto.CloneOf(r1)
	late.Session = after
	reportr, err := c.ReportExecution(ctx, late)
	must(t, err)
	if !reportr.Replayed {
		t.Fatal(reportr)
	}
	evidence(t, dir, "t10-matrix", map[string]any{"safety_first": job1, "never_started": job2, "concurrent": job3, "failed_before_start": startFailure, "history_after_old_proof": history, "resource_pending": p,
		"same_key_concurrent_replays": 1, "finalize_stop_race": raceWant, "accepted_original_epoch": e4.OriginalEpoch, "resource_receipt": ack, "takeover_epoch": s2.SessionEpoch})
}

func verifySafetyFacts(t *testing.T, ctx context.Context, db *sql.DB, requests []*pb.StopEvidenceRequest) {
	t.Helper()
	for _, req := range requests {
		var body, sha []byte
		var id string
		must(t, db.QueryRowContext(ctx, "SELECT evidence_id,body,digest FROM execution_safety_evidence WHERE evidence_id=?", req.EvidenceId).Scan(&id, &body, &sha))
		if id != req.EvidenceId || string(body) != string(req.Body) || string(sha) != string(req.Sha256) {
			t.Fatal(id)
		}
	}
}

func wp3HistoricalReplacement(t *testing.T, ctx context.Context, db *sql.DB, cl outbox.Claim, original *pb.ReportExecutionRequest) *pb.ReportExecutionRequest {
	t.Helper()
	tx, err := db.BeginTx(ctx, nil)
	must(t, err)
	defer tx.Rollback()
	p := original.Report
	res, err := tx.ExecContext(ctx, "INSERT INTO execution_attempts(execution_unit_id,attempt_no,executor_id,executor_session_epoch,status) VALUES (?,2,?,?,'AUTHORIZED')", p.ExecutionUnitId, p.ExecutorId, p.OriginalEpoch)
	must(t, err)
	id, err := res.LastInsertId()
	must(t, err)
	var envelope generation.Envelope
	must(t, json.Unmarshal(cl.Envelope, &envelope))
	envelope.AttemptID = id
	envelope.MessageID = fmt.Sprintf("execute-%d", id)
	body, err := json.Marshal(envelope)
	must(t, err)
	command := sha256.Sum256(body)
	launch := fmt.Sprintf("%032x", id)
	_, err = tx.ExecContext(ctx, "INSERT INTO outbox_events(message_id,attempt_id,command_kind,envelope,status,claim_generation) VALUES(?,?,'EXECUTE',?,'PUBLISHED',1)", envelope.MessageID, id, string(body))
	must(t, err)
	_, err = tx.ExecContext(ctx, "INSERT INTO execution_receipts(message_id,attempt_id,volume_id,journal_seq,body_digest) VALUES(?,?,?,?,?)", envelope.MessageID, id, p.VolumeId, 50000000+id, command[:])
	must(t, err)
	_, err = tx.ExecContext(ctx, "INSERT INTO execution_start_grants(attempt_id,request_id,launch_id,expires_at) VALUES(?,?,?,TIMESTAMPADD(SECOND,5,UTC_TIMESTAMP(6)))", id, launch, launch)
	must(t, err)
	_, err = tx.ExecContext(ctx, "UPDATE execution_units SET current_attempt_id=?,status='DISPATCHED' WHERE id=?", id, p.ExecutionUnitId)
	must(t, err)
	must(t, tx.Commit())
	return resubmit(t, original, func(x *pb.ExecutionReport) {
		x.AttemptId, x.MessageId, x.LaunchId, x.CommandSha256 = id, envelope.MessageID, launch, command[:]
	})
}
