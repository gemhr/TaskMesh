package session

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	driver "github.com/go-sql-driver/mysql"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func validateReceipt(r *pb.CommandReceipt) error {
	i := r.GetSession()
	if !validIdentity(i.GetExecutorId(), i.GetInstanceId(), i.GetCredential()) || !opaquePattern.MatchString(i.GetVolumeId()) ||
		i.GetSessionEpoch() < 1 || r.GetOriginalEpoch() < 1 || r.GetJournalSeq() < 1 || r.GetExecutionUnitId() < 1 || r.GetAttemptId() < 1 ||
		len(r.GetMessageId()) < 1 || len(r.GetMessageId()) > 64 || len(r.GetBodySha256()) != sha256.Size {
		return status.Error(codes.InvalidArgument, "invalid command receipt")
	}
	return nil
}

type commandFacts struct {
	active         bool
	stopped        bool
	attemptState   string
	resourceBacked bool
	resourceReady  bool
	launch         string
}

func commandFactsLocked(ctx context.Context, tx *sql.Tx, r *pb.CommandReceipt) (commandFacts, error) {
	var f commandFacts
	var job int64
	var environment sql.NullInt64
	err := tx.QueryRowContext(ctx, "SELECT job_id,environment_run_id FROM execution_units WHERE id=?", r.ExecutionUnitId).Scan(&job, &environment)
	if err != nil {
		return f, commandMissing(err)
	}
	var stopped bool
	err = tx.QueryRowContext(ctx, `SELECT stop_reason IS NOT NULL, status NOT IN ('GENERATING','ACTIVE')
  FROM jobs WHERE id=? FOR SHARE`, job).Scan(&f.stopped, &stopped)
	if err != nil {
		return f, commandMissing(err)
	}
	if environment.Valid {
		var id int64
		if err = tx.QueryRowContext(ctx, "SELECT id FROM environment_runs WHERE id=? AND job_id=? FOR SHARE", environment.Int64, job).Scan(&id); err != nil {
			return f, commandMissing(err)
		}
	}
	var current sql.NullInt64
	var kind, unitState string
	var plan int
	err = tx.QueryRowContext(ctx, `SELECT current_attempt_id,kind,status,plan_key FROM execution_units
  WHERE id=? AND job_id=? FOR UPDATE`, r.ExecutionUnitId, job).Scan(&current, &kind, &unitState, &plan)
	if err != nil {
		return f, commandMissing(err)
	}
	f.resourceBacked = kind == "VERSION"
	if kind != "INDEPENDENT" && (!f.resourceBacked || !environment.Valid) {
		return f, status.Error(codes.FailedPrecondition, "invalid resource unit")
	}
	if err = lockCommandSession(ctx, tx, r.Session); err != nil {
		return f, err
	}

	if f.resourceBacked && !f.stopped && !stopped && current.Valid && current.Int64 == r.AttemptId && r.OriginalEpoch == r.Session.SessionEpoch {
		var rid, token int64
		if err = tx.QueryRowContext(ctx, "SELECT resource_id,resource_fencing_token FROM execution_attempts WHERE id=? AND execution_unit_id=?", r.AttemptId, r.ExecutionUnitId).Scan(&rid, &token); err != nil {
			return f, commandMissing(err)
		}
		f.resourceReady, err = lockControlledResource(ctx, tx, rid, environment.Int64, token, r.Session.ExecutorId)
		if err != nil {
			return f, err
		}
		if f.resourceReady {
			var risk bool
			if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM execution_units u JOIN execution_attempts a ON a.execution_unit_id=u.id
 JOIN execution_start_grants g ON g.attempt_id=a.id LEFT JOIN resource_safety_settlements p ON p.attempt_id=a.id
 WHERE u.environment_run_id=? AND a.id<>? AND p.attempt_id IS NULL)`, environment.Int64, r.AttemptId).Scan(&risk); err != nil {
				return f, err
			}
			f.resourceReady = !risk
		}
	}
	var target string
	var original int64
	var resource, token sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT executor_id,executor_session_epoch,status,resource_id,resource_fencing_token FROM execution_attempts
  WHERE id=? AND execution_unit_id=? FOR UPDATE`, r.AttemptId, r.ExecutionUnitId).Scan(&target, &original, &f.attemptState, &resource, &token)
	if err != nil {
		return f, commandMissing(err)
	}
	if target != r.Session.ExecutorId || original != r.OriginalEpoch {
		return f, status.Error(codes.PermissionDenied, "command belongs to another session")
	}
	if original != r.Session.SessionEpoch {
		var known bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM executor_registrations
   WHERE executor_id=? AND session_epoch=?)`, target, original).Scan(&known); err != nil {
			return f, err
		}
		if !known {
			return f, status.Error(codes.FailedPrecondition, "original volume ownership cannot be verified")
		}
	}
	var body []byte
	var outbox string
	var generationNo int64
	err = tx.QueryRowContext(ctx, `SELECT envelope,status,claim_generation FROM outbox_events
  WHERE message_id=? AND attempt_id=? AND command_kind='EXECUTE' FOR SHARE`, r.MessageId, r.AttemptId).Scan(&body, &outbox, &generationNo)
	if err != nil {
		return f, commandMissing(err)
	}
	var manifestDigest string
	if err = tx.QueryRowContext(ctx, "SELECT digest FROM manifests WHERE job_id=?", job).Scan(&manifestDigest); err != nil {
		return f, commandMissing(err)
	}
	digest := sha256.Sum256(body)
	var cases int
	if f.resourceBacked {
		if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM case_executions WHERE execution_unit_id=?", r.ExecutionUnitId).Scan(&cases); err != nil {
			return f, err
		}
	}
	var envelope generation.Envelope
	if !bytes.Equal(r.BodySha256, digest[:]) || json.Unmarshal(body, &envelope) != nil ||
		envelope != (generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: r.MessageId, UnitID: r.ExecutionUnitId, AttemptID: r.AttemptId,
			ExecutorID: target, Epoch: original, ManifestID: job, Digest: manifestDigest, PlanKey: plan, ResourceID: resource.Int64, ResourceToken: token.Int64, CaseCount: cases}) {
		return f, status.Error(codes.DataLoss, "command envelope differs from center")
	}
	if generationNo == 0 && outbox != "VOID" {
		return f, status.Error(codes.Unavailable, "command not yet claimed for publication")
	}
	f.active = !f.stopped && !stopped && current.Valid && current.Int64 == r.AttemptId && unitState == "DISPATCHED" && outbox != "VOID"
	if f.resourceBacked && f.active && original == r.Session.SessionEpoch {
		var bound bool
		if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM dispatchable_resource_attempts WHERE attempt_id=?)", r.AttemptId).Scan(&bound); err != nil {
			return f, err
		}
		if !bound {
			return f, status.Error(codes.FailedPrecondition, "resource binding unavailable")
		}
	}
	var closed bool
	err = tx.QueryRowContext(ctx, `SELECT g.launch_id,EXISTS(SELECT 1 FROM execution_safety_evidence e WHERE e.attempt_id=g.attempt_id)
 FROM execution_start_grants g WHERE g.attempt_id=?`, r.AttemptId).Scan(&f.launch, &closed)
	if closed {
		f.active = false
	}
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return f, err
}

func lockCommandSession(ctx context.Context, tx *sql.Tx, i *pb.SessionIdentity) error {
	var epoch int64
	err := tx.QueryRowContext(ctx, "SELECT session_epoch FROM executor_nodes WHERE id=? FOR SHARE", i.ExecutorId).Scan(&epoch)
	if errors.Is(err, sql.ErrNoRows) || err == nil && epoch != i.SessionEpoch {
		return status.Error(codes.FailedPrecondition, "session no longer current")
	}
	if err != nil {
		return err
	}
	var volume string
	var retired, live bool
	var hash []byte
	err = tx.QueryRowContext(ctx, `SELECT b.volume_id,b.retired,r.credential_hash,n.lease_until>UTC_TIMESTAMP(6)
 FROM executor_bindings b JOIN executor_registrations r USING(executor_id) JOIN executor_nodes n ON n.id=b.executor_id
 WHERE b.executor_id=? AND r.instance_id=? AND r.session_epoch=?`, i.ExecutorId, i.InstanceId, epoch).Scan(&volume, &retired, &hash, &live)
	if errors.Is(err, sql.ErrNoRows) {
		return status.Error(codes.PermissionDenied, "invalid session identity")
	}
	if err != nil {
		return err
	}
	digest := sha256.Sum256(i.Credential)
	if retired || volume != i.VolumeId || subtle.ConstantTimeCompare(hash, digest[:]) != 1 {
		return status.Error(codes.PermissionDenied, "invalid session binding")
	}
	if !live {
		return status.Error(codes.FailedPrecondition, "session expired")
	}
	return nil
}

func commandMissing(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return status.Error(codes.NotFound, "official command binding not found")
	}
	return err
}

func registered(ctx context.Context, tx *sql.Tx, r *pb.CommandReceipt) (bool, error) {
	var seq, attempt int64
	var volume string
	var digest []byte
	err := tx.QueryRowContext(ctx, `SELECT journal_seq,attempt_id,volume_id,body_digest FROM execution_receipts
  WHERE message_id=?`, r.MessageId).Scan(&seq, &attempt, &volume, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if seq != r.JournalSeq || attempt != r.AttemptId || volume != r.Session.VolumeId || !bytes.Equal(digest, r.BodySha256) {
		return false, status.Error(codes.DataLoss, "receipt identity conflicts with registered receipt")
	}
	return true, nil
}

func (s *Service) RecordReceipt(ctx context.Context, r *pb.CommandReceipt) (*pb.ReceiptDecision, error) {
	if err := validateReceipt(r); err != nil {
		return nil, err
	}
	if r.OriginalEpoch != r.Session.SessionEpoch {
		return nil, status.Error(codes.FailedPrecondition, "historical command requires reconciliation")
	}
	return transact(ctx, s.commandGate, func(ctx context.Context, tx *sql.Tx) (*pb.ReceiptDecision, error) {
		f, err := commandFactsLocked(ctx, tx, r)
		if err != nil {
			return nil, err
		}
		exists, err := registered(ctx, tx, r)
		if err != nil {
			return nil, err
		}
		kind := pb.ReceiptDecision_VOID
		if f.launch != "" && !f.active {
			return &pb.ReceiptDecision{Kind: pb.ReceiptDecision_OBSERVE_ONLY, HistoricalLaunchId: f.launch}, nil
		}
		if !f.active || (f.attemptState != "ASSIGNED" && f.attemptState != "RECEIVED" && f.attemptState != "AUTHORIZED") {
			return &pb.ReceiptDecision{Kind: kind}, nil
		}
		if !exists {
			if f.attemptState != "ASSIGNED" {
				return nil, status.Error(codes.FailedPrecondition, "receipt state inconsistent")
			}
			if _, err = tx.ExecContext(ctx, `INSERT INTO execution_receipts(message_id,attempt_id,volume_id,journal_seq,body_digest)
    VALUES (?,?,?,?,?)`, r.MessageId, r.AttemptId, r.Session.VolumeId, r.JournalSeq, r.BodySha256); err != nil {
				var mysqlErr *driver.MySQLError
				if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
					return nil, status.Error(codes.DataLoss, "receipt sequence already belongs to another command")
				}
				return nil, err
			}
			if err = changed(tx.ExecContext(ctx, `UPDATE execution_attempts SET status='RECEIVED' WHERE id=? AND status='ASSIGNED'`, r.AttemptId)); err != nil {
				return nil, err
			}
		}
		return &pb.ReceiptDecision{Kind: pb.ReceiptDecision_REGISTERED}, nil
	}, s.db, s.gate)
}

func (s *Service) ReconcileExecution(ctx context.Context, r *pb.CommandReceipt) (*pb.ReceiptDecision, error) {
	if err := validateReceipt(r); err != nil {
		return nil, err
	}
	if r.OriginalEpoch >= r.Session.SessionEpoch {
		return nil, status.Error(codes.FailedPrecondition, "expected historical epoch")
	}
	return transact(ctx, s.commandGate, func(ctx context.Context, tx *sql.Tx) (*pb.ReceiptDecision, error) {
		f, err := commandFactsLocked(ctx, tx, r)
		if err != nil {
			return nil, err
		}
		if _, err = registered(ctx, tx, r); err != nil {
			return nil, err
		}
		if f.launch != "" {
			return &pb.ReceiptDecision{Kind: pb.ReceiptDecision_OBSERVE_ONLY, HistoricalLaunchId: f.launch}, nil
		}
		if !f.active || f.attemptState == "REVOKED" {
			return &pb.ReceiptDecision{Kind: pb.ReceiptDecision_VOID}, nil
		}
		if f.attemptState != "ASSIGNED" && f.attemptState != "RECEIVED" {
			return nil, status.Error(codes.FailedPrecondition, "historical attempt requires operator review")
		}
		if err = changed(tx.ExecContext(ctx, `UPDATE execution_attempts SET status='REVOKED'
   WHERE id=? AND status IN ('ASSIGNED','RECEIVED')`, r.AttemptId)); err != nil {
			return nil, err
		}
		// VOID 是历史撤销事实，原信封和原登记保留，新 attempt 由 Scheduler 决定。
		if _, err = tx.ExecContext(ctx, `UPDATE outbox_events SET status='VOID',owner=NULL,lease_until=NULL
   WHERE message_id=? AND status IN ('PENDING','CLAIMED')`, r.MessageId); err != nil {
			return nil, err
		}
		return &pb.ReceiptDecision{Kind: pb.ReceiptDecision_VOID}, nil
	}, s.db, s.gate)
}

func (s *Service) AuthorizeStart(ctx context.Context, r *pb.AuthorizeStartRequest) (*pb.StartGrant, error) {
	receipt := r.GetReceipt()
	if err := validateReceipt(receipt); err != nil {
		return nil, err
	}
	if !opaquePattern.MatchString(r.GetRequestId()) {
		return nil, status.Error(codes.InvalidArgument, "invalid start request identity")
	}
	if receipt.OriginalEpoch != receipt.Session.SessionEpoch {
		return nil, status.Error(codes.FailedPrecondition, "historical session cannot start")
	}
	return transact(ctx, s.commandGate, func(ctx context.Context, tx *sql.Tx) (*pb.StartGrant, error) {
		f, err := commandFactsLocked(ctx, tx, receipt)
		if err != nil {
			return nil, err
		}
		if f.stopped {
			exists, err := registered(ctx, tx, receipt)
			if err != nil {
				return nil, err
			}
			if exists {
				return nil, status.Error(codes.FailedPrecondition, "job stopped")
			}
		}
		if f.resourceBacked && !f.resourceReady {
			return nil, status.Error(codes.FailedPrecondition, "resource-backed start is unavailable")
		}
		if !f.active || (f.attemptState != "RECEIVED" && f.attemptState != "AUTHORIZED") {
			return nil, status.Error(codes.FailedPrecondition, "attempt is not eligible to start")
		}
		exists, err := registered(ctx, tx, receipt)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, status.Error(codes.FailedPrecondition, "receipt is not registered")
		}
		if f.launch == "" {
			if f.attemptState != "RECEIVED" {
				return nil, status.Error(codes.FailedPrecondition, "authorization state inconsistent")
			}
			var id [16]byte
			if _, err = rand.Read(id[:]); err != nil {
				return nil, err
			}
			if err = changed(tx.ExecContext(ctx, `INSERT INTO execution_start_grants(attempt_id,request_id,launch_id,expires_at)
   SELECT ?,?,?,LEAST(lease_until,TIMESTAMPADD(SECOND,5,UTC_TIMESTAMP(6))) FROM executor_nodes
   WHERE id=? AND lease_until>UTC_TIMESTAMP(6)`, receipt.AttemptId, r.RequestId, hex.EncodeToString(id[:]), receipt.Session.ExecutorId)); err != nil {
				return nil, err
			}
			if err = changed(tx.ExecContext(ctx, `UPDATE execution_attempts SET status='AUTHORIZED' WHERE id=? AND status='RECEIVED'`, receipt.AttemptId)); err != nil {
				return nil, err
			}
		}
		var grant pb.StartGrant
		var remaining int64
		err = tx.QueryRowContext(ctx, `SELECT request_id,launch_id,TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),LEAST(expires_at,lease_until))
   FROM execution_start_grants JOIN executor_nodes ON id=? WHERE attempt_id=?`, receipt.Session.ExecutorId, receipt.AttemptId).
			Scan(&grant.RequestId, &grant.LaunchId, &remaining)
		if err != nil {
			return nil, err
		}
		if grant.RequestId != r.RequestId {
			return nil, status.Error(codes.AlreadyExists, "attempt has another authorization request")
		}
		if remaining < 1000 {
			return nil, status.Error(codes.FailedPrecondition, "start grant expired; recovery required")
		}
		if f.resourceBacked {
			var resourceRemaining int64
			if err = tx.QueryRowContext(ctx, `SELECT TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),r.lease_until)
 FROM execution_attempts a JOIN environment_resources r ON r.id=a.resource_id WHERE a.id=?`, receipt.AttemptId).Scan(&resourceRemaining); err != nil {
				return nil, err
			}
			remaining = min(remaining, resourceRemaining)
			if remaining < 1000 {
				return nil, status.Error(codes.FailedPrecondition, "resource lease expired")
			}
		}
		grant.RemainingMs = remaining / 1000
		return &grant, nil
	}, s.db, s.gate)
}

func changed(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return status.Error(codes.FailedPrecondition, "command state changed")
	}
	return err
}
