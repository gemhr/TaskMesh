package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
)

// 资源发布复用原 Outbox，专用两连接与 Controller 控制池分离。
func runResourceDispatch(ctx context.Context, cfg mysql.Config, log *slog.Logger) {
	cfg.MaxOpen, cfg.MaxIdle = 2, 2
	var instance [16]byte
	if _, err := rand.Read(instance[:]); err != nil {
		log.Error("resource_dispatch_identity", "error", err)
		return
	}
	owner := "resource-" + hex.EncodeToString(instance[:])
	for ctx.Err() == nil {
		if err := dispatchResources(ctx, cfg, owner); err != nil && ctx.Err() == nil {
			log.Warn("resource_dispatch_retry", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func dispatchResources(ctx context.Context, cfg mysql.Config, owner string) error {
	db, err := mysql.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	defer observability.From(ctx).TrackPool("dispatcher", db)()
	// 发布池在 Dispatcher 尾部确认结束后关闭。
	publisher, err := broker.NewPublishPool(context.WithoutCancel(ctx), broker.PoolConfig{
		Connections: 1, Channels: 1, Window: 64, GlobalWindow: 64, ConfirmTimeout: 5 * time.Second, IOTimeout: 3 * time.Second})
	if err != nil {
		return err
	}
	defer func() {
		tail, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = publisher.Close(tail)
	}()
	cfgDispatch := outbox.DefaultDispatchConfig(owner)
	cfgDispatch.Budget, cfgDispatch.ClaimBatch, cfgDispatch.ReceiptWorkers = 64, 64, 8
	cfgDispatch.IdleDelay = 100 * time.Millisecond
	d, err := outbox.NewDispatcher(outbox.NewResourceStore(db), publisher, cfgDispatch)
	if err != nil {
		return err
	}
	_, err = d.Run(ctx)
	return err
}
