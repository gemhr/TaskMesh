package session

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func keepWP3Lease(t *testing.T, ctx context.Context, c pb.ExecutorControlClient, req *pb.RegisterExecutorRequest, s *pb.ExecutorSession) {
	t.Helper()
	child, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	t.Cleanup(func() { cancel(); <-done })
	go func() {
		defer close(done)
		tick := time.NewTicker(3 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-child.Done():
				return
			case <-tick.C:
				call, stop := context.WithTimeout(child, time.Second)
				_, err := c.Heartbeat(call, heart(req, s))
				stop()
				if err != nil && child.Err() == nil {
					t.Errorf("fixture heartbeat: %v", err)
				}
			}
		}
	}()
}

// Legally bound fixture records simulate completed processes, never OS observations.
// T1–T4 and registration remain formal in both scale experiments.
func seedWP3Attempts(t *testing.T, ctx context.Context, db *sql.DB, id *pb.SessionIdentity, job int64, limit int, withT8 bool) []*pb.ReportExecutionRequest {
	t.Helper()
	tx, err := db.BeginTx(ctx, nil)
	must(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "INSERT INTO execution_receipts(message_id,attempt_id,volume_id,journal_seq,body_digest) SELECT o.message_id,a.id,?,a.id,UNHEX(SHA2(CAST(o.envelope AS CHAR),256)) FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id JOIN outbox_events o ON o.attempt_id=a.id WHERE u.job_id=? AND u.plan_key<?", id.VolumeId, job, limit)
	must(t, err)
	_, err = tx.ExecContext(ctx, "INSERT INTO execution_start_grants(attempt_id,request_id,launch_id,expires_at) SELECT a.id,LOWER(LPAD(HEX(a.id),32,'0')),LOWER(LPAD(HEX(a.id),32,'0')),TIMESTAMPADD(SECOND,5,UTC_TIMESTAMP(6)) FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id WHERE u.job_id=? AND u.plan_key<?", job, limit)
	must(t, err)
	_, err = tx.ExecContext(ctx, "UPDATE execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id JOIN outbox_events o ON o.attempt_id=a.id SET a.status='AUTHORIZED',o.status='PUBLISHED' WHERE u.job_id=? AND u.plan_key<?", job, limit)
	must(t, err)
	rows, err := tx.QueryContext(ctx, "SELECT u.id,a.id,o.message_id,g.launch_id,r.body_digest FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id JOIN execution_receipts r ON r.attempt_id=a.id JOIN execution_start_grants g ON g.attempt_id=a.id JOIN outbox_events o ON o.attempt_id=a.id WHERE u.job_id=? AND u.plan_key<? ORDER BY a.id", job, limit)
	must(t, err)
	at := time.Now().UnixMicro()
	body, err := json.Marshal(result.ExecutionResult{Outcome: "SUCCESS", EndedUS: at, GroupStopped: true})
	must(t, err)
	sum := sha256.Sum256(body)
	out := make([]*pb.ReportExecutionRequest, 0, limit)
	for rows.Next() {
		x := &pb.ExecutionReport{ProtocolVersion: 1, JobId: job, ReportSeq: 1, FinalSeq: 1, ExecutorId: id.ExecutorId, VolumeId: id.VolumeId,
			OriginalEpoch: id.SessionEpoch, OriginalInstanceId: id.InstanceId, ResultBody: body, ResultSha256: sum[:], StartedUs: at - 1000}
		must(t, rows.Scan(&x.ExecutionUnitId, &x.AttemptId, &x.MessageId, &x.LaunchId, &x.CommandSha256))
		d, e := result.Digest(x)
		must(t, e)
		out = append(out, &pb.ReportExecutionRequest{Session: id, Report: x, ReportSha256: d[:]})
	}
	must(t, rows.Err())
	must(t, rows.Close())
	if len(out) != limit {
		t.Fatal(len(out), limit)
	}
	if withT8 {
		type wire struct {
			Attempt int64
			Launch  string
			Digest  []byte
		}
		for start := 0; start < len(out); start += 500 {
			items := out[start:min(start+500, len(out))]
			values := make([]wire, len(items))
			for j, r := range items {
				values[j] = wire{r.Report.AttemptId, r.Report.LaunchId, r.ReportSha256}
			}
			payload, e := json.Marshal(values)
			must(t, e)
			_, err = tx.ExecContext(ctx, "INSERT INTO execution_reports(attempt_id,report_seq,protocol_version,launch_id,digest,result_digest,result_body,started_us,stop_reason,accepted_epoch,original_epoch,conclusion) SELECT k.id,1,1,k.launch,FROM_BASE64(k.digest),?,?,?,'',?,?,'FINISHED' FROM JSON_TABLE(?, '$[*]' COLUMNS(id BIGINT PATH '$.Attempt', launch CHAR(32) PATH '$.Launch', digest VARCHAR(64) PATH '$.Digest')) k", sum[:], body, at-1000, id.SessionEpoch, id.SessionEpoch, string(payload))
			must(t, err)
		}
		_, err = tx.ExecContext(ctx, "UPDATE execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id SET a.status='FINISHED',u.status='RUNNING' WHERE u.job_id=? AND u.plan_key<?", job, limit)
		must(t, err)
	}
	must(t, tx.Commit())
	return out
}

func TestExecutionT10Capacity(t *testing.T) {
	ctx, db, dir := real(t)
	endpoint := serveFixture(t, ctx, New(db))
	main := client(t, endpoint)
	reg := request("t10-scale", 1)
	s, err := main.RegisterExecutor(ctx, reg)
	must(t, err)
	id := authIdentity(reg, s)
	keepWP3Lease(t, ctx, main, reg, s)
	var clients [4]pb.ExecutorControlClient
	for i := range clients {
		clients[i] = client(t, endpoint)
	}
	for _, n := range []int{1000, 10000} {
		setup := time.Now()
		job := planCommands(t, ctx, db, reg.ExecutorId, fmt.Sprintf("t10-scale-%d", n), n)
		reports := seedWP3Attempts(t, ctx, db, id, job, n, true)
		proofs := make([]*pb.StopEvidenceRequest, n)
		for i, r := range reports {
			proofs[i] = safetyRequest(t, id, safetyFact(r.Report))
		}
		prep := time.Since(setup)
		before := db.Stats()
		round := controlLoadWith(t, ctx, db, n, 0, 4, 2*time.Second, func(call context.Context, i, k int) error {
			ack, e := clients[k%4].ReportStopEvidence(call, proofs[i])
			if e == nil && (ack.Replayed || ack.Decision != result.Safe || ack.EvidenceId != proofs[i].EvidenceId) {
				return status.Error(codes.DataLoss, "wrong T10 authority")
			}
			return e
		})
		after := db.Stats()
		if round.Success != n {
			t.Fatal(round)
		}
		replays := controlLoadWith(t, ctx, db, min(n, 100), 0, 4, 2*time.Second, func(call context.Context, i, k int) error {
			ack, e := clients[k%4].ReportStopEvidence(call, proofs[i])
			if e == nil && (!ack.Replayed || ack.Decision != result.Safe) {
				return status.Error(codes.DataLoss, "wrong T10 replay")
			}
			return e
		})
		if replays.Success != min(n, 100) {
			t.Fatal(replays)
		}
		conflicts := 0
		for _, r := range reports[:5] {
			x := safetyFact(r.Report)
			x.Observation.PID++
			_, err = main.ReportStopEvidence(ctx, safetyRequest(t, id, x))
			expectControl(t, err, codes.AlreadyExists)
			conflicts++
		}
		start := time.Now()
		must(t, aggregation.FinalizeJob(ctx, db, job))
		finalMS := time.Since(start).Milliseconds()
		rows, err := db.QueryContext(ctx, "SELECT a.id,e.evidence_id,e.body,e.digest,r.digest,u.status,j.status,e.decision FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id JOIN jobs j ON j.id=u.job_id JOIN execution_safety_evidence e ON e.attempt_id=a.id JOIN execution_reports r ON r.attempt_id=a.id WHERE u.job_id=? ORDER BY a.id", job)
		must(t, err)
		i := 0
		for rows.Next() {
			var attempt int64
			var eid, unitStatus, jobStatus, decision string
			var body, digest, reportDigest []byte
			must(t, rows.Scan(&attempt, &eid, &body, &digest, &reportDigest, &unitStatus, &jobStatus, &decision))
			if i == n || reports[i].Report.AttemptId != attempt || eid != proofs[i].EvidenceId || !bytes.Equal(body, proofs[i].Body) ||
				!bytes.Equal(digest, proofs[i].Sha256) || !bytes.Equal(reportDigest, reports[i].ReportSha256) || unitStatus != "COMPLETED" ||
				jobStatus != "COMPLETED" || decision != "SAFE" {
				t.Fatal(i, attempt, eid, unitStatus, jobStatus, decision)
			}
			i++
		}
		must(t, rows.Err())
		must(t, rows.Close())
		if i != n {
			t.Fatal(i, n)
		}
		evidence(t, dir, fmt.Sprintf("t10-capacity-%d", n), map[string]any{"prepared_ms": prep.Milliseconds(), "first": round, "replays": replays,
			"stable_conflicts": conflicts, "rows_independently_matched": i, "job_finalize_ms": finalMS, "pool_wait_count": after.WaitCount - before.WaitCount,
			"pool_wait_us": (after.WaitDuration - before.WaitDuration).Microseconds(), "synthetic_linux_observation": true})
	}
}
