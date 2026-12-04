package controller

import (
	"context"
	"log/slog"
	"os"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/config"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/controller/session"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/control"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"google.golang.org/grpc"
)

func Run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	mysqlCfg, err := mysql.FromEnv()
	if err != nil {
		return err
	}
	db, err := mysql.Open(ctx, mysqlCfg)
	if err != nil {
		return err
	}
	defer db.Close()
	leaseCfg := mysqlCfg
	leaseCfg.MaxOpen, leaseCfg.MaxIdle = session.LeasePoolOpen, session.LeasePoolIdle
	leaseDB, err := mysql.Open(ctx, leaseCfg)
	if err != nil {
		return err
	}
	defer leaseDB.Close()
	sessions := session.NewWithLeasePool(db, leaseDB)

	conn, err := broker.Dial(ctx, 5*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = conn.CloseDeadline(time.Now().Add(cfg.ShutdownTimeout)) }()
	if target := os.Getenv("TASKMESH_PROVISION_EXECUTOR_ID"); target != "" {
		ch, err := conn.Channel()
		if err != nil {
			return err
		}
		_, err = broker.Declare(ch, target)
		_ = ch.Close()
		if err != nil {
			return err
		}
	}
	address := os.Getenv("TASKMESH_GRPC_ADDR")
	if address == "" {
		address = "127.0.0.1:9090"
	}
	sweepCtx, stopSweep := context.WithCancel(ctx)
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		jobstop.New(db).RunSweep(sweepCtx, log)
	}()
	lifecycleDone := make(chan struct{})
	go func() { defer close(lifecycleDone); aggregation.RunLifecycle(sweepCtx, db, log) }()
	scheduleDone := make(chan struct{})
	go func() { defer close(scheduleDone); scheduler.New(db).Run(sweepCtx, log) }()
	resourceDone := make(chan struct{})
	go func() { defer close(resourceDone); sessions.RunResourceSettlement(sweepCtx, log) }()
	dispatchDone := make(chan struct{})
	go func() { defer close(dispatchDone); runResourceDispatch(sweepCtx, mysqlCfg, log) }()
	defer func() {
		stopSweep()
		<-sweepDone
		<-lifecycleDone
		<-scheduleDone
		<-dispatchDone
		<-resourceDone
	}()
	err = control.Serve(ctx, address, cfg.ShutdownTimeout, func(address string) {
		log.Info("service_started", "grpc_address", address, "mysql", "connected", "rabbitmq", "connected")
	}, func(server *grpc.Server) { pb.RegisterExecutorControlServer(server, sessions) })
	log.Info("service_stopping")
	return err
}
