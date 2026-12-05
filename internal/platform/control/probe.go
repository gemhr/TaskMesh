package control

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	controlv1 "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/gemhr/TaskMesh/internal/platform/observability"
)

const Service = "taskmesh-controller"

type identity struct {
	controlv1.UnimplementedProbeServer
}

func (identity) Identify(context.Context, *emptypb.Empty) (*controlv1.Identity, error) {
	return &controlv1.Identity{Service: Service}, nil
}

func Serve(ctx context.Context, address string, timeout time.Duration, started func(string), register ...func(*grpc.Server)) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen for gRPC: %w", err)
	}
	options := []grpc.ServerOption{grpc.MaxConcurrentStreams(64)}
	if m := observability.From(ctx); m != nil {
		options = append(options, grpc.UnaryInterceptor(m.Unary))
	}
	server := grpc.NewServer(options...)
	controlv1.RegisterProbeServer(server, identity{})
	for _, fn := range register {
		fn(server)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	started(listener.Addr().String())
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		stopped := make(chan struct{})
		go func() { server.GracefulStop(); close(stopped) }()
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-stopped:
		case <-timer.C:
			server.Stop()
			<-stopped
		}
		if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return err
		}
		return nil
	}
}

func Identify(ctx context.Context, target string, wait bool) (string, error) {
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return "", err
	}
	defer conn.Close()
	response, err := controlv1.NewProbeClient(conn).Identify(ctx, &emptypb.Empty{}, grpc.WaitForReady(wait))
	if err != nil {
		return "", err
	}
	if response.GetService() != Service {
		return "", fmt.Errorf("unexpected Controller identity %q", response.GetService())
	}
	return response.GetService(), nil
}
