package outbox

import (
	"context"
	"database/sql"
	"encoding/binary"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	amqp "github.com/rabbitmq/amqp091-go"
)

// MySQL 标准明文连接，仅在隔离实验中使用。等待服务端对 COMMIT
// 返回 OK，再关闭客户端连接，精确制造提交成功但调用方收不到回包。
func commitResponseProxy(t *testing.T, upstream string) (string, *atomic.Bool, <-chan byte) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	requireOK(t, err)
	t.Cleanup(func() { _ = l.Close() })
	replies := make(chan byte, 1)
	var armed atomic.Bool
	go func() {
		for {
			local, e := l.Accept()
			if e != nil {
				return
			}
			upstreamConn, e := net.DialTimeout("tcp", upstream, time.Second)
			if e != nil {
				_ = local.Close()
				continue
			}
			go func() {
				defer local.Close()
				defer upstreamConn.Close()
				var waiting atomic.Bool
				go func() {
					defer upstreamConn.Close()
					_ = forwardPackets(upstreamConn, local, func(data []byte) bool {
						if len(data) == 7 && data[0] == 3 && string(data[1:]) == "COMMIT" && armed.CompareAndSwap(true, false) {
							waiting.Store(true)
						}
						return true
					})
				}()
				_ = forwardPackets(local, upstreamConn, func(data []byte) bool {
					if !waiting.CompareAndSwap(true, false) {
						return true
					}
					if len(data) > 0 {
						replies <- data[0]
					}
					return false
				})
			}()
		}
	}()
	return l.Addr().String(), &armed, replies
}

func forwardPackets(dst io.Writer, src io.Reader, route func([]byte) bool) error {
	var header [4]byte
	for {
		if _, err := io.ReadFull(src, header[:]); err != nil {
			return err
		}
		size := int(binary.LittleEndian.Uint32(header[:]) & 0xffffff)
		data := make([]byte, size)
		if _, err := io.ReadFull(src, data); err != nil {
			return err
		}
		if !route(data) {
			return nil
		}
		if _, err := dst.Write(header[:]); err != nil {
			return err
		}
		if _, err := dst.Write(data); err != nil {
			return err
		}
	}
}

type armCommitStore struct {
	*Store
	arm  *atomic.Bool
	once bool
}

func (s *armCommitStore) SettleBatch(ctx context.Context, b []Observation) ([]Verdict, ClaimStats, error) {
	if !s.once {
		s.once = true
		s.arm.Store(true)
	}
	return s.Store.SettleBatch(ctx, b)
}
func verifyLostCommitWP3(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel, cfg mysql.Config) {
	expected := map[string]auditMessage{}
	_, queue := addRoute(t, ctx, db, ch, "f4-lost", 1, expected)
	addr, arm, replies := commitResponseProxy(t, cfg.Addr)
	cfg.Addr, cfg.MaxOpen, cfg.MaxIdle = addr, 1, 1
	separate, err := mysql.Open(ctx, cfg)
	requireOK(t, err)
	defer separate.Close()
	s := &armCommitStore{Store: New(separate), arm: arm}
	p := newRealPool(t, ctx, 8)
	stats := runReal(t, ctx, s, p, configReal("f4-lost", 1))
	select {
	case b := <-replies:
		if b != 0 {
			t.Fatalf("服务端不是 OK 0x%02x", b)
		}
	default:
		t.Fatal("未截获真实 COMMIT 响应")
	}
	if stats.Published != 1 || stats.Resolves != 1 || stats.SettlementErrors != 1 || stats.HandedOff != 0 {
		t.Fatal(stats)
	}
	for id := range expected {
		state := persistSnapshot(t, ctx, db, id)
		if state.Observations != 1 || state.Generation != 1 || state.Status != "PUBLISHED" {
			t.Fatal(state)
		}
	}
	auditQueues(t, ctx, ch, map[string]int{queue: 1}, expected)
	writeWP3(t, "f4-lost-commit", map[string]any{"server_commit_reply": "0x00 OK，已在客户端接收前截断", "stats": stats, "messages": 1})
	t.Log("截获真实 MySQL COMMIT 成功响应并断链，主库重读证明提交，仅一条观察和一条 Broker 消息")
}
