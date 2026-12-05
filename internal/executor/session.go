package executor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	jitter "math/rand/v2"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func runRegistered(ctx context.Context, target, id string, r *journal.Receiver, log *slog.Logger, mode string, syncMode int, execution executionConfig) error {
	m := observability.From(ctx)
	options := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if m != nil {
		options = append(options, grpc.WithUnaryInterceptor(m.Client))
	}
	conn, err := grpc.NewClient(target, options...)
	if err != nil {
		return err
	}
	defer conn.Close()
	client := pb.NewExecutorControlClient(conn)
	var instance [16]byte
	if _, err = rand.Read(instance[:]); err != nil {
		return err
	}
	credential := make([]byte, 32)
	if _, err = rand.Read(credential); err != nil {
		return err
	}
	req := &pb.RegisterExecutorRequest{ExecutorId: id, VolumeId: r.VolumeID(), InstanceId: hex.EncodeToString(instance[:]), Credential: credential, Capabilities: "INDEPENDENT"}
	s, remaining, err := register(ctx, client, req)
	if err != nil {
		return fmt.Errorf("register Executor: %w", err)
	}
	authority, revoke := context.WithCancel(context.Background())
	defer revoke()
	m.Set("executor_slots", execution.slots)
	m.Set("executor_sessions", 1)
	defer m.Set("executor_sessions", 0)
	expiry := time.AfterFunc(remaining, revoke)
	defer expiry.Stop()
	c, err := NewCommandConsumer(r, broker.ConsumerSession{ExecutorID: s.ExecutorId, VolumeID: s.VolumeId, Epoch: s.SessionEpoch}, broker.DefaultConsumerConfig())
	if err != nil {
		return err
	}
	// 启动日志只记录中心已提交的绑定，凭据不进入日志。
	log.Info("service_started", "controller", "taskmesh-controller", "executor_id", id, "journal_volume_id", r.VolumeID(), "epoch", s.SessionEpoch, "journal_mode", mode, "synchronous", syncMode)
	done := make(chan error, 1)
	controlCtx, stopControl := context.WithCancel(ctx)
	stopOnLoss := context.AfterFunc(authority, stopControl)
	manager := NewCommandControl(authority, client, r, &pb.SessionIdentity{
		ExecutorId: id, VolumeId: r.VolumeID(), SessionEpoch: s.SessionEpoch, InstanceId: req.InstanceId, Credential: req.Credential,
	})
	stopDone := make(chan struct{})
	go func() { defer close(stopDone); manager.pullStops(controlCtx, log, revoke) }()
	executionDone := make(chan struct{})
	if execution.slots > 0 {
		go func() { defer close(executionDone); manager.execute(controlCtx, execution, log) }()
	} else {
		close(executionDone)
	}
	reportDone := make(chan struct{})
	go func() {
		defer close(reportDone)
		manager.reportResults(controlCtx, defaultReportWorkers, &reporterStats{}, log, revoke)
	}()
	safetyDone := make(chan struct{})
	go func() {
		defer close(safetyDone)
		manager.reportSafety(controlCtx, defaultReportWorkers, &reporterStats{}, log, revoke)
	}()
	scanDone := make(chan struct{})
	go func() { defer close(scanDone); manager.scan(controlCtx, log) }()
	defer func() {
		stopOnLoss()
		stopControl()
		<-scanDone
		<-executionDone
		<-reportDone
		<-stopDone
		<-safetyDone
	}()
	go func() {
		for {
			err := c.RunAuthorized(ctx, authority)
			var pause *broker.PauseError
			if !errors.As(err, &pause) || pause.Reason != string(journal.NeedsReconcile) {
				done <- err
				return
			}
			log.Warn("consumer_paused", "error", err)
			for waitSession(controlCtx, time.Second) {
				allowed, checkErr := r.HistoricalAck(controlCtx, pause.MessageID)
				if checkErr == nil && allowed {
					break
				}
			}
			if controlCtx.Err() != nil {
				done <- controlCtx.Err()
				return
			}
		}
	}()
	beat, cancelBeat := context.WithCancel(ctx)
	defer cancelBeat()
	beats := make(chan error, 1)
	go func() { beats <- heartbeat(beat, authority, client, req, s.SessionEpoch, expiry, log) }()
	var consumerErr error
	for {
		select {
		case e := <-done:
			done = nil
			if e != nil {
				consumerErr = e
				log.Warn("consumer_paused", "error", e)
			}
		case e := <-beats:
			if e != nil {
				revoke()
			}
			if done != nil {
				<-done
			}
			log.Info("service_stopping")
			return e
		case <-ctx.Done():
			if done != nil {
				<-done
			}
			<-beats
			log.Info("service_stopping")
			return nil
		case <-authority.Done():
			if ctx.Err() == nil {
				m.Event("executor_session_end", "authority_lost", 1)
				log.Warn("executor_authority_lost", "executor_id", id, "epoch", s.SessionEpoch)
			}
			cancelBeat()
			if done != nil {
				<-done
			}
			<-beats
			return errors.Join(errors.New("executor session expired or revoked"), consumerErr)
		}
	}
}

func sameSession(s *pb.ExecutorSession, r *pb.RegisterExecutorRequest, epoch int64) bool {
	return s.GetExecutorId() == r.ExecutorId && s.GetVolumeId() == r.VolumeId && s.GetInstanceId() == r.InstanceId &&
		s.GetSessionEpoch() > 0 && (epoch == 0 || s.GetSessionEpoch() == epoch) && s.GetLeaseRemainingMs() > 0 && s.GetLeaseRemainingMs() <= 15000
}

func register(ctx context.Context, c pb.ExecutorControlClient, r *pb.RegisterExecutorRequest) (*pb.ExecutorSession, time.Duration, error) {
	var last error
	for i := 0; i < 10; i++ {
		start := time.Now()
		call, cancel := context.WithTimeout(ctx, time.Second)
		s, err := c.RegisterExecutor(call, r)
		cancel()
		if err == nil {
			if !sameSession(s, r, 0) {
				return nil, 0, errors.New("invalid registered session")
			}
			remaining := time.Duration(s.LeaseRemainingMs)*time.Millisecond - time.Since(start)
			if remaining <= 0 {
				return nil, 0, errors.New("registration already expired")
			}
			return s, remaining, nil
		}
		last = err
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.AlreadyExists:
		default:
			return nil, 0, err
		}
		if !waitSession(ctx, min(250*time.Millisecond<<i, 3*time.Second)) {
			return nil, 0, ctx.Err()
		}
	}
	return nil, 0, last
}

func heartbeat(ctx, authority context.Context, c pb.ExecutorControlClient, r *pb.RegisterExecutorRequest, epoch int64, expiry *time.Timer, log *slog.Logger) error {
	delay := 5 * time.Second
	failures := 0
	for {
		bounded, cancel := context.WithCancel(ctx)
		cancelOnLoss := context.AfterFunc(authority, cancel)
		ready := waitSession(bounded, delay)
		cancelOnLoss()
		cancel()
		if !ready {
			if ctx.Err() != nil {
				return nil
			}
			return authority.Err()
		}
		if authority.Err() != nil {
			return authority.Err()
		}
		start := time.Now()
		call, stop := context.WithTimeout(ctx, time.Second)
		s, err := c.Heartbeat(call, &pb.HeartbeatRequest{ExecutorId: r.ExecutorId, SessionEpoch: epoch, InstanceId: r.InstanceId, Credential: r.Credential})
		stop()
		if ctx.Err() != nil {
			return nil
		}
		switch status.Code(err) {
		case codes.OK:
			if !sameSession(s, r, epoch) {
				log.Warn("heartbeat_receipt_rejected", "executor_id", r.ExecutorId, "epoch", epoch, "error_category", "invalid_receipt", "remaining_ms", s.GetLeaseRemainingMs())
				return errors.New("invalid heartbeat session")
			}
			remaining := time.Duration(s.LeaseRemainingMs)*time.Millisecond - time.Since(start)
			if remaining <= 0 || authority.Err() != nil {
				log.Warn("heartbeat_receipt_rejected", "executor_id", r.ExecutorId, "epoch", epoch, "error_category", "confirmation_expired", "remaining_ms", remaining.Milliseconds())
				return errors.New("heartbeat lease no longer valid")
			}
			expiry.Reset(remaining)
			delay = 5 * time.Second
			if failures > 0 {
				log.Info("heartbeat_recovered", "executor_id", r.ExecutorId, "epoch", epoch, "failed_requests", failures)
				failures = 0
			}
		case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
			failures++
			if failures == 1 {
				log.Warn("heartbeat_retry_started", "executor_id", r.ExecutorId, "epoch", epoch, "error_category", observability.RPCOutcome(err))
			}
			delay = time.Second
		default:
			log.Warn("heartbeat_rejected", "executor_id", r.ExecutorId, "epoch", epoch, "error_category", observability.RPCOutcome(err))
			return err
		}
	}
}

func waitSession(ctx context.Context, base time.Duration) bool {
	// 心跳保留 5 秒平均值，避免集中续租。
	delta := base / 10
	timer := time.NewTimer(base - delta + time.Duration(jitter.Int64N(int64(2*delta)+1)))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
