package session

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"net"
	"sync/atomic"
	"testing"

	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	platform "github.com/gemhr/TaskMesh/internal/platform/mysql"
	driver "github.com/go-sql-driver/mysql"
)

// 只对本实验连接拦截一次真实 MySQL COMMIT OK，读到服务端确认后断开客户端连接。
type commitReplyDrop struct {
	net.Conn
	targeted bool
	dropped  *atomic.Int32
}

func (c *commitReplyDrop) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if err == nil && n == len(p) && len(p) == 11 && p[4] == 3 && bytes.Equal(p[5:], []byte("COMMIT")) && c.dropped.Load() == 0 {
		c.targeted = true
	}
	return n, err
}
func (c *commitReplyDrop) Read(p []byte) (int, error) {
	if !c.targeted {
		return c.Conn.Read(p)
	}
	c.targeted = false
	var header [4]byte
	if _, err := io.ReadFull(c.Conn, header[:]); err != nil {
		return 0, err
	}
	size := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
	if size < 1 || size > 1024 {
		return 0, io.ErrUnexpectedEOF
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(c.Conn, body); err != nil {
		return 0, err
	}
	if body[0] == 0 {
		c.dropped.Add(1)
	}
	_ = c.Conn.Close()
	return 0, io.ErrUnexpectedEOF
}

func TestSchedulerWP1UnknownCommit(t *testing.T) {
	ctx, db, dir := real(t)
	c := client(t, serveFixture(t, ctx, New(db)))
	request := request("stage9-unknown", 1)
	session, err := c.RegisterExecutor(ctx, request)
	must(t, err)
	job, _ := versionPlan(t, ctx, db, "unknown", "unknown", 1, true)
	environment := envID(t, ctx, db, job)
	resource := addResource(t, ctx, db, "unknown", "unknown", request.ExecutorId, "HEALTHY")
	cfg, err := platform.FromEnv()
	must(t, err)
	var dropped atomic.Int32
	dial := net.Dialer{Timeout: cfg.Timeout}
	driver.RegisterDialContext("wp1-commit-fault", func(ctx context.Context, addr string) (net.Conn, error) {
		raw, e := dial.DialContext(ctx, "tcp", addr)
		if e != nil {
			return nil, e
		}
		return &commitReplyDrop{Conn: raw, dropped: &dropped}, nil
	})
	defer driver.DeregisterDialContext("wp1-commit-fault")
	dsn := driver.NewConfig()
	dsn.Net, dsn.Addr, dsn.User, dsn.Passwd, dsn.DBName = "wp1-commit-fault", cfg.Addr, cfg.User, cfg.Password, cfg.Database
	dsn.Timeout, dsn.ReadTimeout, dsn.WriteTimeout = cfg.Timeout, cfg.Timeout, cfg.Timeout
	connector, err := driver.NewConnector(dsn)
	must(t, err)
	transport := sql.OpenDB(connector)
	defer transport.Close()
	service := scheduler.New(transport)
	candidate := scheduler.Candidate{Job: job, Environment: environment, Resource: resource, Executor: request.ExecutorId, Epoch: session.SessionEpoch}
	recovered, err := service.Allocate(ctx, candidate)
	must(t, err)
	if dropped.Load() != 1 || recovered.Token != 1 {
		t.Fatal(dropped.Load(), recovered)
	}
	var leases, attempts, commands int
	must(t, db.QueryRowContext(ctx, `SELECT
 (SELECT COUNT(*) FROM resource_leases WHERE environment_run_id=?),
 (SELECT COUNT(*) FROM execution_attempts WHERE execution_unit_id=?),
 (SELECT COUNT(*) FROM outbox_events WHERE attempt_id=?)`, environment, recovered.Unit, recovered.Attempt).Scan(&leases, &attempts, &commands))
	if leases != 1 || attempts != 1 || commands != 1 {
		t.Fatal(leases, attempts, commands)
	}
	evidence(t, dir, "commit-response-loss", map[string]any{"consumed_server_commit_OK": dropped.Load(), "binding": recovered, "leases": leases, "attempts": attempts, "outbox": commands})
}
