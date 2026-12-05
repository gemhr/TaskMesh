package controller

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/config"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/history"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/controller/session"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/control"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
	"google.golang.org/grpc"
)

func controllerMySQLConfig() (mysql.Config, error) {
	mysqlCfg, err := mysql.FromEnv()
	if err != nil {
		return mysql.Config{}, err
	}
	if _, configured := os.LookupEnv("TASKMESH_MYSQL_MAX_IDLE"); !configured {
		mysqlCfg.MaxIdle = min(mysqlCfg.MaxOpen, 8)
	}
	// mysql.Pool 在客户端插值模式下固定使用 utf8mb4。
	switch mode := os.Getenv("TASKMESH_CONTROLLER_MYSQL_INTERPOLATE"); mode {
	case "", "1":
		mysqlCfg.InterpolateParams = true
	case "0":
	default:
		return mysql.Config{}, fmt.Errorf("TASKMESH_CONTROLLER_MYSQL_INTERPOLATE must be 0 or 1")
	}
	return mysqlCfg, nil
}

func Run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	mysqlCfg, err := controllerMySQLConfig()
	if err != nil {
		return err
	}
	archiveMode := os.Getenv("TASKMESH_CASE_HISTORY_ARCHIVE")
	if archiveMode != "" && archiveMode != "0" && archiveMode != "1" {
		return fmt.Errorf("TASKMESH_CASE_HISTORY_ARCHIVE must be 0 or 1")
	}
	retention := 30 * 24 * time.Hour
	if raw := os.Getenv("TASKMESH_CASE_HISTORY_RETENTION_DAYS"); raw != "" {
		days, err := strconv.Atoi(raw)
		if err != nil || days < 1 || days > 3650 {
			return fmt.Errorf("TASKMESH_CASE_HISTORY_RETENTION_DAYS must be between 1 and 3650")
		}
		retention = time.Duration(days) * 24 * time.Hour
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
	m := observability.From(ctx)
	defer m.TrackPool("controller_main", db)()
	defer m.TrackPool("controller_lease", leaseDB)()
	defer observability.ObserveMySQL(ctx, mysqlCfg, log)()
	sessions := session.NewWithLeasePool(db, leaseDB)
	sessions.TrackAdmission(m)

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
	if archiveMode == "1" {
		archiveCfg := mysqlCfg
		archiveCfg.MaxOpen, archiveCfg.MaxIdle = 1, 1
		archiveDB, err := mysql.Pool(archiveCfg)
		if err != nil {
			stopSweep()
			return err
		}
		defer archiveDB.Close()
		defer m.TrackPool("controller_history_archive", archiveDB)()
		archiveDone := make(chan struct{})
		go func() {
			defer close(archiveDone)
			history.NewArchiver(archiveDB).Run(sweepCtx, log, retention)
		}()
		defer func() {
			stopSweep()
			<-archiveDone
		}()
	}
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
