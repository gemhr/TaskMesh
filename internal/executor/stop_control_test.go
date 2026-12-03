package executor

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stopPageStep struct {
	after, through int64
	reply          *pb.ExecutionControlReply
	err            error
}

type stopPageFixture struct {
	pb.ExecutorControlClient
	mu        sync.Mutex
	remaining []stopPageStep
	mismatch  error
}

func (f *stopPageFixture) GetExecutionControl(_ context.Context, r *pb.ExecutionControlRequest, _ ...grpc.CallOption) (*pb.ExecutionControlReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.remaining) == 0 {
		return &pb.ExecutionControlReply{}, nil
	}
	x := f.remaining[0]
	f.remaining = f.remaining[1:]
	if r.AfterAttemptId != x.after || r.ThroughAttemptId != x.through || !r.BoundedScan {
		f.mismatch = fmt.Errorf("cursor got %d/%d want %d/%d", r.AfterAttemptId, r.ThroughAttemptId, x.after, x.through)
		return nil, status.Error(codes.DataLoss, f.mismatch.Error())
	}
	return x.reply, x.err
}

func TestStopPollRetriesPageAndRewindsForLegacy(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	r, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(t.TempDir(), "stops.sqlite"), ExecutorID: "stop-poll"})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	intent := func(job int64) *pb.ExecutionStopIntent {
		return &pb.ExecutionStopIntent{JobId: job, AttemptId: job, ExecutionUnitId: job, OriginalEpoch: 1,
			OriginalInstanceId: "old", StopRequestId: fmt.Sprint(job), StopVersion: 1, Source: "OPERATOR",
			Reason: "fixture", AcceptedAt: "2026-12-03T05:00:00.000000Z"}
	}
	f := &stopPageFixture{remaining: []stopPageStep{
		{reply: &pb.ExecutionControlReply{ThroughAttemptId: 4, NextAfterAttemptId: 1, Intents: []*pb.ExecutionStopIntent{intent(1)}}},
		{after: 1, through: 4, err: status.Error(codes.Unavailable, "fixture transient failure")},
		{after: 1, through: 4, reply: &pb.ExecutionControlReply{NextAfterAttemptId: 2, Intents: []*pb.ExecutionStopIntent{intent(2)}}},
		{reply: &pb.ExecutionControlReply{NextAfterAttemptId: 1, Intents: []*pb.ExecutionStopIntent{intent(1)}}},
		{after: 1, reply: &pb.ExecutionControlReply{Intents: []*pb.ExecutionStopIntent{intent(2)}}},
	}}
	control := NewCommandControl(ctx, f, r, &pb.SessionIdentity{ExecutorId: "stop-poll", VolumeId: r.VolumeID(), SessionEpoch: 1})
	done := make(chan struct{})
	go func() {
		defer close(done)
		control.pullStops(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), cancel)
	}()
	for {
		found, e := r.JobStopped(ctx, 2)
		if e != nil {
			t.Fatal(e)
		}
		if found {
			break
		}
		if !waitSession(ctx, 20*time.Millisecond) {
			t.Fatal(ctx.Err())
		}
	}
	cancel()
	<-done
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.mismatch != nil || len(f.remaining) != 0 {
		t.Fatal(f.mismatch, len(f.remaining))
	}
}
