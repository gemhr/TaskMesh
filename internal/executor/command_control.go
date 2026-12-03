package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"sync"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// CommandControl shares the resident gRPC connection and cancels with session authority.
type CommandControl struct {
	authority       context.Context
	client          pb.ExecutorControlClient
	identity        *pb.SessionIdentity
	journal         *journal.Receiver
	startGates      [64]sync.Mutex
	activeExecution sync.Map
}

func NewCommandControl(authority context.Context, client pb.ExecutorControlClient, store *journal.Receiver, identity *pb.SessionIdentity) *CommandControl {
	return &CommandControl{authority: authority, client: client, journal: store, identity: identity}
}

func (c *CommandControl) receipt(x journal.Receipt) *pb.CommandReceipt {
	return &pb.CommandReceipt{Session: c.identity, MessageId: x.Envelope.MessageID, JournalSeq: x.Seq,
		BodySha256: x.Digest, OriginalEpoch: x.Envelope.Epoch, ExecutionUnitId: x.Envelope.UnitID, AttemptId: x.Envelope.AttemptID}
}

func controlCall[T any](ctx context.Context, invoke func(context.Context) (*T, error)) (*T, error) {
	var last error
	for i := range 3 {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		call, cancel := context.WithTimeout(ctx, 2*time.Second)
		result, err := invoke(call)
		cancel()
		switch status.Code(err) {
		case codes.OK:
			return result, nil
		case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
			last = err
		default:
			return nil, err
		}
		if i < 2 && !waitSession(ctx, 250*time.Millisecond<<i) {
			return nil, ctx.Err()
		}
	}
	return nil, last
}

func (c *CommandControl) RegisterReceipt(ctx context.Context, x journal.Receipt) error {
	r := c.receipt(x)
	historical := r.OriginalEpoch < c.identity.SessionEpoch
	rpc := c.client.RecordReceipt
	if historical {
		rpc = c.client.ReconcileExecution
	}
	decision, err := controlCall(ctx, func(ctx context.Context) (*pb.ReceiptDecision, error) { return rpc(ctx, r) })
	if err != nil {
		return err
	}
	if historical && (x.State == "REPORT_PENDING" || x.State == "UNCERTAIN" || x.State == "DONE") {
		if decision.GetKind() != pb.ReceiptDecision_OBSERVE_ONLY {
			return status.Error(codes.DataLoss, "historical execution is missing its center launch grant")
		}
		return c.journal.NoteExecutionReconciled(ctx, x.Seq, decision.GetHistoricalLaunchId())
	}
	switch decision.GetKind() {
	case pb.ReceiptDecision_REGISTERED:
		return c.journal.ApplyControl(ctx, x, "REGISTERED", false, "", "")
	case pb.ReceiptDecision_VOID:
		return c.journal.ApplyControl(ctx, x, "VOID", historical, "", "")
	case pb.ReceiptDecision_OBSERVE_ONLY:
		return c.journal.ApplyControl(ctx, x, "UNCERTAIN", historical, "", decision.HistoricalLaunchId)
	default:
		return errors.New("未知中心收件裁决")
	}
}

// AuthorizeStart requires a reserved local slot. The returned deadline is local and
// conservative. A restarted caller must revalidate through the same method before use.
func (c *CommandControl) AuthorizeStart(ctx context.Context, x journal.Receipt) (*pb.StartGrant, time.Time, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.authority, cancel)
	defer stop()
	if c.authority.Err() != nil {
		return nil, time.Time{}, c.authority.Err()
	}
	if x.Envelope.Epoch != c.identity.SessionEpoch || (x.State != "REGISTERED" && x.State != "AUTHORIZED") {
		return nil, time.Time{}, errors.New("无效的本地授权候选")
	}
	stopped, err := c.journal.JobStopped(ctx, x.Envelope.ManifestID)
	if err != nil {
		return nil, time.Time{}, err
	}
	if stopped {
		return nil, time.Time{}, journal.ErrJobStopped
	}
	digest := sha256.Sum256([]byte(c.identity.VolumeId + ":" + x.Envelope.MessageID))
	requestID := hex.EncodeToString(digest[:16])
	r := &pb.AuthorizeStartRequest{Receipt: c.receipt(x), RequestId: requestID}
	var sent time.Time
	result, err := controlCall(ctx, func(ctx context.Context) (*pb.StartGrant, error) {
		sent = time.Now()
		return c.client.AuthorizeStart(ctx, r)
	})
	if err != nil {
		return nil, time.Time{}, err
	}
	deadline := sent.Add(time.Duration(result.GetRemainingMs()) * time.Millisecond)
	if result.GetRequestId() != requestID || result.GetLaunchId() == "" || !time.Now().Before(deadline) {
		return nil, time.Time{}, errors.New("无效或过期的启动授权")
	}
	if x.State == "REGISTERED" {
		if err = c.journal.ApplyControl(ctx, x, "AUTHORIZED", false, requestID, result.LaunchId); err != nil {
			return nil, time.Time{}, err
		}
	} else {
		saved, launch, err := c.journal.StartIdentity(ctx, x.Seq)
		if err != nil {
			return nil, time.Time{}, err
		}
		if saved != requestID || launch != result.LaunchId {
			return nil, time.Time{}, errors.New("本地启动授权与中心冲突")
		}
	}
	if ctx.Err() != nil || c.authority.Err() != nil || !time.Now().Before(deadline) {
		return nil, time.Time{}, errors.New("持久化后启动授权已不可用")
	}
	return result, deadline, nil
}

func (c *CommandControl) scan(ctx context.Context, log *slog.Logger) {
	var after int64
	idle := 250 * time.Millisecond
	for ctx.Err() == nil {
		batch, err := c.journal.ScanControl(ctx, c.identity.SessionEpoch, after, journal.MaxBatch)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Warn("control_scan_failed", "error", err)
		}
		progressed := false
		for _, x := range batch {
			after = x.Seq
			if err = c.RegisterReceipt(ctx, x); err != nil {
				if ctx.Err() != nil {
					return
				}
				switch status.Code(err) {
				case codes.DataLoss, codes.PermissionDenied, codes.InvalidArgument, codes.NotFound:
					if blockErr := c.journal.BlockControl(ctx, x, err.Error()); blockErr != nil {
						log.Warn("receipt_block_failed", "message_id", x.Envelope.MessageID, "error", blockErr)
					} else {
						log.Warn("receipt_control_blocked", "message_id", x.Envelope.MessageID, "error", err)
					}
				default:
					log.Warn("receipt_control_pending", "message_id", x.Envelope.MessageID, "error", err)
				}
			} else {
				progressed = true
			}
		}
		if progressed {
			idle = 250 * time.Millisecond
		}
		if len(batch) == journal.MaxBatch {
			continue
		}
		after = 0
		if !waitSession(ctx, idle) {
			return
		}
		if !progressed {
			idle = min(5*time.Second, 2*idle)
		}
	}
}
