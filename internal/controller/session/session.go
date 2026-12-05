package session

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"errors"
	"regexp"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	driver "github.com/go-sql-driver/mysql"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gemhr/TaskMesh/internal/platform/observability"
)

var nodePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
var opaquePattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

const leaseSeconds = 15

type Service struct {
	pb.UnimplementedExecutorControlServer
	db, leaseDB                  *sql.DB
	gate                         chan struct{}
	heartbeatGate, heartbeatWait chan struct{}
	renewalGate, renewalWait     chan struct{}
	controlGate                  chan struct{}
	commandGate                  chan struct{}
	resultGate, safetyGate       chan struct{}
	registerGate                 chan struct{}
	resourceLeaseSeconds         int
}

func New(db *sql.DB) *Service { return NewWithLeasePool(db, db) }

const LeasePoolOpen, LeasePoolIdle = 8, 8

// NewWithLeasePool 保留心跳和续期的数据库连接。两类额度之和不超过独立池上限。
func NewWithLeasePool(db, leaseDB *sql.DB) *Service {
	return &Service{
		db: db, leaseDB: leaseDB,
		gate:          make(chan struct{}, 64),
		heartbeatGate: make(chan struct{}, 6), heartbeatWait: make(chan struct{}, 24),
		renewalGate: make(chan struct{}, 2), renewalWait: make(chan struct{}, 12),
		controlGate: make(chan struct{}, 8), commandGate: make(chan struct{}, 4), resultGate: make(chan struct{}, 2),
		safetyGate: make(chan struct{}, 2), registerGate: make(chan struct{}, 8),
		resourceLeaseSeconds: 900,
	}
}

func (s *Service) TrackAdmission(m *observability.Metrics) {
	m.TrackGate("global", s.gate)
	m.TrackGate("heartbeat_execution", s.heartbeatGate)
	m.TrackGate("heartbeat_wait", s.heartbeatWait)
	m.TrackGate("renew_execution", s.renewalGate)
	m.TrackGate("renew_wait", s.renewalWait)
	m.TrackGate("register_execution", s.registerGate)
	m.TrackGate("control_execution", s.controlGate)
	m.TrackGate("command_execution", s.commandGate)
	m.TrackGate("t8_execution", s.resultGate)
	m.TrackGate("t10_execution", s.safetyGate)
}

func (s *Service) RegisterExecutor(ctx context.Context, r *pb.RegisterExecutorRequest) (*pb.ExecutorSession, error) {
	if !validIdentity(r.GetExecutorId(), r.GetInstanceId(), r.GetCredential()) || !opaquePattern.MatchString(r.GetVolumeId()) || r.GetCapabilities() != "INDEPENDENT" {
		return nil, status.Error(codes.InvalidArgument, "invalid executor registration")
	}
	return transact(ctx, s.registerGate, func(ctx context.Context, tx *sql.Tx) (*pb.ExecutorSession, error) {
		id := r.ExecutorId
		if _, err := tx.ExecContext(ctx, `INSERT INTO executor_nodes(id,session_epoch,lease_until,capabilities)
  VALUES (?,0,UTC_TIMESTAMP(6),'INDEPENDENT') ON DUPLICATE KEY UPDATE id=executor_nodes.id`, id); err != nil {
			return nil, err
		}
		var current int64
		if err := tx.QueryRowContext(ctx, "SELECT session_epoch FROM executor_nodes WHERE id=? FOR UPDATE", id).Scan(&current); err != nil {
			return nil, err
		}
		var volume string
		var retired bool
		err := tx.QueryRowContext(ctx, "SELECT volume_id,retired FROM executor_bindings WHERE executor_id=?", id).Scan(&volume, &retired)
		if errors.Is(err, sql.ErrNoRows) {
			if current != 0 {
				return nil, status.Error(codes.FailedPrecondition, "existing node requires explicit onboarding")
			}
			if _, err = tx.ExecContext(ctx, "INSERT INTO executor_bindings(executor_id,volume_id) VALUES (?,?)", id, r.VolumeId); err != nil {
				var e *driver.MySQLError
				if errors.As(err, &e) && e.Number == 1062 {
					return nil, status.Error(codes.FailedPrecondition, "volume already bound")
				}
				return nil, err
			}
			volume = r.VolumeId
		} else if err != nil {
			return nil, err
		}
		if retired || volume != r.VolumeId {
			return nil, status.Error(codes.FailedPrecondition, "volume or node unavailable")
		}
		digest := sha256.Sum256(r.Credential)
		var epoch int64
		var hash []byte
		err = tx.QueryRowContext(ctx, `SELECT session_epoch,credential_hash FROM executor_registrations
   WHERE executor_id=? AND instance_id=?`, id, r.InstanceId).Scan(&epoch, &hash)
		if err == nil {
			if subtle.ConstantTimeCompare(hash, digest[:]) != 1 {
				return nil, status.Error(codes.PermissionDenied, "invalid registration credential")
			}
			if epoch != current {
				return nil, status.Error(codes.FailedPrecondition, "registration superseded")
			}
			return readLease(ctx, tx, id, volume, r.InstanceId, epoch)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		if current > 0 {
			var live bool
			if err = tx.QueryRowContext(ctx, "SELECT lease_until>UTC_TIMESTAMP(6) FROM executor_nodes WHERE id=?", id).Scan(&live); err != nil {
				return nil, err
			}
			if live {
				return nil, status.Error(codes.AlreadyExists, "executor lease already active")
			}
		}
		epoch = current + 1
		if _, err = tx.ExecContext(ctx, `INSERT INTO executor_registrations
   (executor_id,instance_id,session_epoch,credential_hash) VALUES (?,?,?,?)`, id, r.InstanceId, epoch, digest[:]); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE executor_nodes SET session_epoch=?, lease_until=TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6))
   WHERE id=?`, epoch, leaseSeconds, id); err != nil {
			return nil, err
		}
		return readLease(ctx, tx, id, volume, r.InstanceId, epoch)
	}, s.db, s.gate)
}

func (s *Service) Heartbeat(ctx context.Context, r *pb.HeartbeatRequest) (*pb.ExecutorSession, error) {
	if !validIdentity(r.GetExecutorId(), r.GetInstanceId(), r.GetCredential()) || r.GetSessionEpoch() < 1 {
		return nil, status.Error(codes.InvalidArgument, "invalid heartbeat")
	}
	release, err := acquireLeaseSlot(ctx, s.heartbeatGate, s.heartbeatWait)
	if err != nil {
		return nil, err
	}
	defer release()
	return transact(ctx, s.gate, func(ctx context.Context, tx *sql.Tx) (*pb.ExecutorSession, error) {
		id := r.ExecutorId
		var epoch int64
		err := tx.QueryRowContext(ctx, "SELECT session_epoch FROM executor_nodes WHERE id=? FOR UPDATE", id).Scan(&epoch)
		if errors.Is(err, sql.ErrNoRows) || err == nil && epoch != r.SessionEpoch {
			return nil, status.Error(codes.FailedPrecondition, "session no longer current")
		}
		if err != nil {
			return nil, err
		}
		var volume string
		var retired bool
		var hash []byte
		err = tx.QueryRowContext(ctx, `SELECT b.volume_id,b.retired,r.credential_hash
  FROM executor_bindings b JOIN executor_registrations r USING(executor_id)
  WHERE b.executor_id=? AND r.instance_id=? AND r.session_epoch=?`, id, r.InstanceId, epoch).Scan(&volume, &retired, &hash)
		if errors.Is(err, sql.ErrNoRows) || err == nil && retired {
			return nil, status.Error(codes.PermissionDenied, "invalid session identity")
		}
		if err != nil {
			return nil, err
		}
		digest := sha256.Sum256(r.Credential)
		if subtle.ConstantTimeCompare(hash, digest[:]) != 1 {
			return nil, status.Error(codes.PermissionDenied, "invalid session credential")
		}
		res, err := tx.ExecContext(ctx, `UPDATE executor_nodes SET lease_until=TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6))
   WHERE id=? AND lease_until>UTC_TIMESTAMP(6)`, leaseSeconds, id)
		if err != nil {
			return nil, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n != 1 {
			return nil, status.Error(codes.FailedPrecondition, "session expired")
		}
		return readLease(ctx, tx, id, volume, r.InstanceId, epoch)
	}, s.leaseDB)
}

func validIdentity(id, instance string, credential []byte) bool {
	return nodePattern.MatchString(id) && opaquePattern.MatchString(instance) && len(credential) == 32
}

func readLease(ctx context.Context, tx *sql.Tx, id, volume, instance string, epoch int64) (*pb.ExecutorSession, error) {
	var remaining int64
	err := tx.QueryRowContext(ctx, `SELECT TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),lease_until)
 FROM executor_nodes WHERE id=?`, id).Scan(&remaining)
	if err != nil {
		return nil, err
	}
	if remaining < 1000 {
		return nil, status.Error(codes.FailedPrecondition, "session expired")
	}
	// UPDATE 和读回使用不同 SQL 语句的时钟。回执预算不能因其间时钟回拨超过协议上限。
	remainingMS := min(remaining/1000, leaseSeconds*1000)
	return &pb.ExecutorSession{ExecutorId: id, VolumeId: volume, InstanceId: instance, SessionEpoch: epoch, LeaseRemainingMs: remainingMS}, nil
}

func acquireSlots(ctx context.Context, gates ...chan struct{}) (func(), error) {
	var acquired int
	release := func() {
		for i := acquired - 1; i >= 0; i-- {
			<-gates[i]
		}
	}
	for _, gate := range gates {
		select {
		case gate <- struct{}{}:
			acquired++
		case <-ctx.Done():
			release()
			return nil, status.FromContextError(ctx.Err()).Err()
		default:
			release()
			return nil, status.Error(codes.ResourceExhausted, "executor control overloaded")
		}
	}
	return release, nil
}

// 关键租约流量容纳短突发。等候者不持有数据库连接或全局执行槽。
func acquireLeaseSlot(ctx context.Context, active, queued chan struct{}) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	release := func() { <-active }
	select {
	case active <- struct{}{}:
		return release, nil
	default:
	}
	operation := observability.Operation(ctx)
	measure := observability.From(ctx).Start("lease_admission_" + operation)
	waitDone, err := acquireSlots(ctx, queued)
	if err != nil {
		measure(observability.RPCOutcome(err))
		return nil, err
	}
	defer waitDone()
	timer := time.NewTimer(60 * time.Millisecond)
	defer timer.Stop()
	select {
	case active <- struct{}{}:
		measure("ok")
		return release, nil
	case <-ctx.Done():
		measure("cancelled")
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-timer.C:
		measure("wait_timeout")
		return nil, status.Error(codes.ResourceExhausted, "executor lease admission timed out")
	}
}

func transact[T any](ctx context.Context, gate chan struct{}, f func(context.Context, *sql.Tx) (*T, error), db *sql.DB, shared ...chan struct{}) (*T, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	release, err := acquireSlots(ctx, append([]chan struct{}{gate}, shared...)...)
	observability.From(ctx).Event("admission_"+observability.Operation(ctx), observability.RPCOutcome(err), 1)
	if err != nil {
		return nil, err
	}
	defer release()
	for i := 0; i < 3; i++ {
		reply, err := once(ctx, db, f)
		if err == nil {
			return reply, nil
		}
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		var mysqlErr *driver.MySQLError
		if !errors.As(err, &mysqlErr) || (mysqlErr.Number != 1205 && mysqlErr.Number != 1213) {
			break
		}
		timer := time.NewTimer(time.Duration(i+1) * 10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
		}
	}
	return nil, status.Error(codes.Unavailable, "executor session database unavailable")
}

func once[T any](ctx context.Context, db *sql.DB, f func(context.Context, *sql.Tx) (*T, error)) (*T, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	response, err := f(ctx, tx)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, status.Error(codes.Unavailable, "session commit outcome unknown")
	}
	return response, nil
}
