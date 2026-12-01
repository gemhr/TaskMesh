package controller

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/gemhr/TaskMesh/internal/config"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/control"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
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

	conn, err := broker.Dial(ctx, 5*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = conn.CloseDeadline(time.Now().Add(cfg.ShutdownTimeout)) }()
	address := os.Getenv("TASKMESH_GRPC_ADDR")
	if address == "" {
		address = "127.0.0.1:9090"
	}
	err = control.Serve(ctx, address, cfg.ShutdownTimeout, func(address string) {
		log.Info("service_started", "grpc_address", address, "mysql", "connected", "rabbitmq", "connected")
	})
	log.Info("service_stopping")
	return err
}
