package executor

import (
	"context"

	"github.com/gemhr/TaskMesh/internal/platform/broker"
)

// ReceiveCommands 由已完成中心注册的 Executor 调用；启动探针不产生会话。
func ReceiveCommands(ctx context.Context, store broker.ReceiptJournal, session broker.ConsumerSession, cfg broker.ConsumerConfig) error {
	c, err := NewCommandConsumer(store, session, cfg)
	if err != nil {
		return err
	}
	return c.Run(ctx)
}

// NewCommandConsumer 允许所有者读取消费状态和控制关闭。
func NewCommandConsumer(store broker.ReceiptJournal, session broker.ConsumerSession, cfg broker.ConsumerConfig) (*broker.Consumer, error) {
	return broker.NewConsumer(store, session, cfg)
}
