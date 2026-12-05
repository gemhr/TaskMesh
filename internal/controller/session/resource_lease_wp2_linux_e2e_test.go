package session

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/control"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type leaseFaultCase struct {
	kind             string
	seconds          int
	first            atomic.Bool
	renewals         atomic.Int32
	confirmedInitial atomic.Int64
	recoveryCount    atomic.Int32
	firstUS          atomic.Int64
	unknownCommitMS  atomic.Int64
	recoveredMS      atomic.Int64
	databasePause    atomic.Bool
}

type leaseFaultProxy struct {
	pb.UnimplementedExecutorControlServer
	upstream     pb.ExecutorControlClient
	disconnected pb.ExecutorControlClient
	db           *sql.DB
	mysql        string
	cases        sync.Map
}

func (p *leaseFaultProxy) RegisterExecutor(ctx context.Context, r *pb.RegisterExecutorRequest) (*pb.ExecutorSession, error) {
	return p.upstream.RegisterExecutor(ctx, r)
}

func (p *leaseFaultProxy) RecordReceipt(ctx context.Context, r *pb.CommandReceipt) (*pb.ReceiptDecision, error) {
	return p.upstream.RecordReceipt(ctx, r)
}

func (p *leaseFaultProxy) ReconcileExecution(ctx context.Context, r *pb.CommandReceipt) (*pb.ReceiptDecision, error) {
	return p.upstream.ReconcileExecution(ctx, r)
}

func (p *leaseFaultProxy) AuthorizeStart(ctx context.Context, r *pb.AuthorizeStartRequest) (*pb.StartGrant, error) {
	return p.upstream.AuthorizeStart(ctx, r)
}

func (p *leaseFaultProxy) ReportExecution(ctx context.Context, r *pb.ReportExecutionRequest) (*pb.ReportExecutionReceipt, error) {
	return p.upstream.ReportExecution(ctx, r)
}

func (p *leaseFaultProxy) GetExecutionControl(ctx context.Context, r *pb.ExecutionControlRequest) (*pb.ExecutionControlReply, error) {
	return p.upstream.GetExecutionControl(ctx, r)
}

func (p *leaseFaultProxy) ReportStopEvidence(ctx context.Context, r *pb.StopEvidenceRequest) (*pb.StopEvidenceReceipt, error) {
	return p.upstream.ReportStopEvidence(ctx, r)
}

func (p *leaseFaultProxy) Heartbeat(ctx context.Context, r *pb.HeartbeatRequest) (*pb.ExecutorSession, error) {
	return p.upstream.Heartbeat(ctx, r)
}

func (p *leaseFaultProxy) AccessResource(ctx context.Context, r *pb.ResourceAccessRequest) (*pb.ResourceAccessReceipt, error) {
	v, ok := p.cases.Load(r.GetResourceId())
	if !ok {
		return p.upstream.AccessResource(ctx, r)
	}
	f := v.(*leaseFaultCase)
	if !r.GetRenew() {
		if f.first.CompareAndSwap(false, true) {
			if f.seconds > 0 {
				if _, err := p.db.ExecContext(ctx, `UPDATE environment_resources SET lease_until=TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6))
 WHERE id=? AND state='OCCUPIED' AND fencing_token=?`, f.seconds, r.ResourceId, r.ResourceFencingToken); err != nil {
					return nil, status.Error(codes.Internal, err.Error())
				}
			}
			f.firstUS.Store(time.Now().UnixMicro())
		}
		ack, err := p.upstream.AccessResource(ctx, r)
		if err == nil {
			f.confirmedInitial.Store(ack.GetLeaseRemainingMs())
		}
		return ack, err
	}
	n := f.renewals.Add(1)
	if f.kind == "budget" {
		if n == 1 {
			ack, err := p.upstream.AccessResource(ctx, r)
			if err != nil {
				return nil, err
			}
			f.unknownCommitMS.Store(ack.GetLeaseRemainingMs())
			<-ctx.Done()
			// 中心确实成功提交；到达已取消的下游流时，成功回执不可采纳。
			return ack, nil
		}
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	switch n {
	case 1:
		return nil, status.Error(codes.ResourceExhausted, "fixture overload")
	case 2:
		return p.disconnected.AccessResource(ctx, r)
	case 3:
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	case 4:
		admin, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := exec.CommandContext(admin, "docker", "pause", p.mysql).Run(); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		f.databasePause.Store(true)
		defer exec.CommandContext(admin, "docker", "unpause", p.mysql).Run()
		ack, err := p.upstream.AccessResource(ctx, r)
		// 观察一次真实连接上的超时，确保故障跨过 RPC 截止点。
		time.Sleep(300 * time.Millisecond)
		return ack, err
	case 5:
		ack, err := p.upstream.AccessResource(ctx, r)
		if err != nil {
			return nil, err
		}
		f.unknownCommitMS.Store(ack.GetLeaseRemainingMs())
		return nil, status.Error(codes.Unavailable, "fixture discarded committed receipt")
	default:
		ack, err := p.upstream.AccessResource(ctx, r)
		if err == nil {
			f.recoveredMS.Store(ack.GetLeaseRemainingMs())
			f.recoveryCount.Add(1)
		}
		return ack, err
	}
}

func TestStage10ResourceLeaseLinux(t *testing.T) {
	_, db, dir := real(t)
	crossing := os.Getenv("TASKMESH_STAGE11_WP2_RUNNER") == "1"
	timeout := 4 * time.Minute
	if crossing {
		timeout = 20 * time.Minute
	}
	ctx, stop := context.WithTimeout(t.Context(), timeout)
	defer stop()
	long := os.Getenv("TASKMESH_STAGE10_RUNNER") == "1"
	p := spawn(t, ctx, dir, "lease-authority", "controller", "TASKMESH_METRICS_ADDR="+os.Getenv("TASKMESH_STAGE11_CONTROLLER_METRICS"))
	p.ready(t, ctx, `"msg":"service_started"`)
	ops := os.Getenv("TASKMESH_STAGE11_WP2_FAULT_OPS") == "1"
	if ops {
		api := spawn(t, ctx, dir, "operations-api", "api", "TASKMESH_METRICS_ADDR=")
		api.ready(t, ctx, `"msg":"service_started"`)
	}
	unused, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	disconnectedAddress := unused.Addr().String()
	must(t, unused.Close())
	proxy := &leaseFaultProxy{db: db, upstream: client(t, os.Getenv("TASKMESH_GRPC_ADDR")),
		disconnected: client(t, disconnectedAddress)}
	prefix := strings.TrimSuffix(os.Getenv("TASKMESH_SESSION_BROKER"), "-rabbitmq-1")
	proxy.mysql = prefix + "-mysql-1"
	serving, cancel := context.WithCancel(ctx)
	defer cancel()
	address := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- control.Serve(serving, "0.0.0.0:0", time.Second, func(s string) { address <- s },
			func(s *grpc.Server) { pb.RegisterExecutorControlServer(s, proxy) })
	}()
	var port string
	select {
	case addr := <-address:
		_, p, err := net.SplitHostPort(addr)
		must(t, err)
		port = p
	case err := <-done:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	id := "stage10-wp2-lease-linux"
	type scenario struct {
		job   int64
		fault *leaseFaultCase
	}
	assets := map[string]map[int]map[string]any{}
	var cases []scenario
	kinds := []string{"recover", "budget", "session"}
	if long {
		kinds = kinds[:1]
	}
	for i, kind := range kinds {
		job, plan := controlledPlan(t, ctx, db, "lease-"+kind, 1, 1)
		raw, err := json.Marshal(plan)
		must(t, err)
		runnerSeconds, safetyTimeout, lease := []string{"39", "55", "55"}[i], 65, []int{42, 15, 55}[i]
		if long {
			runnerSeconds, safetyTimeout, lease = "117", 150, 0
			if crossing {
				runnerSeconds, safetyTimeout = "960", 1020
			}
		}
		assets[fmt.Sprintf("%x", sha256.Sum256(raw))] = map[int]map[string]any{
			0: {"Executable": "lease.sh", "Args": []string{runnerSeconds}, "TimeoutSeconds": safetyTimeout},
		}
		cases = append(cases, scenario{job: job, fault: &leaseFaultCase{kind: kind, seconds: lease}})
	}
	evidence(t, dir, "lease-assets", assets)
	must(t, os.WriteFile(filepath.Join(dir, "lease.sh"), []byte(`#!/bin/sh
set -eu
echo $$ > pid.tmp
mv pid.tmp pid
trap 'echo TERM > term; exit 0' TERM
sleep "$1" & wait $!
echo '["PASS"]' > case-results.json
echo completed > completed
`), 0600))
	amqp, err := broker.Dial(ctx, 4*time.Second)
	must(t, err)
	defer amqp.Close()
	channel, err := amqp.Channel()
	must(t, err)
	defer channel.Close()
	_, err = broker.Declare(channel, id)
	must(t, err)
	name := prefix + "-lease-linux"
	docker := func(args ...string) []byte {
		t.Helper()
		out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %s: %v %s", args[0], err, out)
		}
		return out
	}
	docker("run", "-d", "--init", "--name", name, "--network", prefix+"_default", "--mount", "type=bind,src="+dir+",dst=/evidence",
		"-e", "TASKMESH_CONTROLLER_TARGET=host.docker.internal:"+port, "-e", "TASKMESH_AMQP_ADDR=rabbitmq:5672",
		"-e", "TASKMESH_AMQP_USER="+os.Getenv("TASKMESH_AMQP_USER"), "-e", "TASKMESH_AMQP_PASSWORD="+os.Getenv("TASKMESH_AMQP_PASSWORD"),
		"-e", "TASKMESH_EXECUTOR_ID="+id, "-e", "TASKMESH_JOURNAL_PATH=/evidence/lease.sqlite",
		"-e", "TASKMESH_EXECUTION_ROOT=/evidence/work", "-e", "TASKMESH_EXECUTION_ASSETS=/tmp/lease-assets.json", "-e", "TASKMESH_EXECUTION_SLOTS=1",
		"python:3.12.6-slim", "/bin/sh", "-ec",
		"cp /evidence/executor-linux /tmp/executor; cp /evidence/lease-assets.json /evidence/lease.sh /tmp/; chmod +x /tmp/executor /tmp/lease.sh; /tmp/executor || :; exec sleep infinity")
	t.Cleanup(func() {
		b, _ := exec.Command("docker", "logs", name).CombinedOutput()
		_ = os.WriteFile(filepath.Join(dir, "executor-lease.log"), b, 0600)
		_ = exec.Command("docker", "rm", "-f", name).Run()
		_ = exec.Command("docker", "unpause", proxy.mysql).Run()
	})
	wait(t, ctx, 12*time.Second, func() bool {
		var n int
		return db.QueryRowContext(ctx, "SELECT COUNT(*) FROM executor_nodes WHERE id=?", id).Scan(&n) == nil && n == 1
	})
	catalog := scheduler.New(db)
	for _, entry := range cases {
		f := entry.fault
		resource, err := catalog.RegisterResource(ctx, "lease-"+f.kind, controlledResource, "lease-"+f.kind, id)
		must(t, err)
		proxy.cases.Store(resource, f)
		must(t, catalog.SetHealth(ctx, resource, "HEALTHY"))
		var launch, work, pidText string
		var attempt, token, epoch int64
		wait(t, ctx, 15*time.Second, func() bool {
			var volume string
			err := db.QueryRowContext(ctx, `SELECT o.launch_id,r.volume_id,a.id,a.resource_fencing_token,a.executor_session_epoch
 FROM controlled_resource_operations o JOIN execution_attempts a ON a.id=o.attempt_id
 JOIN execution_receipts r ON r.attempt_id=a.id WHERE a.resource_id=?`, resource).Scan(&launch, &volume, &attempt, &token, &epoch)
			if err != nil {
				return false
			}
			work = filepath.Join(dir, "work", volume, launch)
			pid, err := os.ReadFile(filepath.Join(work, "pid"))
			pidText = strings.TrimSpace(string(pid))
			return err == nil && pidText != ""
		})
		docker("exec", name, "sh", "-ec", `kill -0 "$1"`, "probe", pidText)
		groupGone := func() bool {
			err := exec.CommandContext(ctx, "docker", "exec", name, "python", "-c",
				"import os,sys\ntry: os.killpg(int(sys.argv[1]),0)\nexcept ProcessLookupError: sys.exit(0)\nsys.exit(1)", pidText).Run()
			return err == nil
		}
		report := map[string]any{"job": entry.job, "resource": resource, "attempt": attempt, "launch": launch, "token": token,
			"epoch": epoch, "pid": pidText, "initial_remaining_ms": f.confirmedInitial.Load(), "first_request_us": f.firstUS.Load()}
		if f.kind == "session" {
			paused := time.Now()
			docker("pause", proxy.mysql)
			wait(t, ctx, 20*time.Second, func() bool {
				_, err := os.Stat(filepath.Join(work, "term"))
				return err == nil
			})
			wait(t, ctx, 5*time.Second, groupGone)
			// 持续不可用跨过中心的完整 Session TTL，避免本地保守截止先到时立刻复通。
			if extra := time.Until(paused.Add(17 * time.Second)); extra > 0 {
				timer := time.NewTimer(extra)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-timer.C:
				}
			}
			docker("unpause", proxy.mysql)
			report["db_sustained_pause_seconds"] = time.Since(paused).Seconds()
			wait(t, ctx, 6*time.Second, func() bool {
				var expired bool
				return db.QueryRowContext(ctx, "SELECT lease_until<=UTC_TIMESTAMP(6) FROM executor_nodes WHERE id=?", id).Scan(&expired) == nil && expired
			})
			report["session_expired"] = true
			var held bool
			must(t, db.QueryRowContext(ctx, `SELECT r.state IN ('OCCUPIED','QUARANTINED') AND o.cleaned_at IS NULL AND r.lease_until>UTC_TIMESTAMP(6)
 FROM environment_resources r JOIN controlled_resource_operations o ON o.attempt_id=? WHERE r.id=?`, attempt, resource).Scan(&held))
			if !held {
				t.Fatal("过期 Session 的资源缺少证明却已释放")
			}
			report["held_without_safety"] = held
		} else {
			waitBudget := 55 * time.Second
			if long {
				waitBudget = 145 * time.Second
				if crossing {
					waitBudget = 17 * time.Minute
				}
			}
			wait(t, ctx, waitBudget, func() bool {
				var count int
				return db.QueryRowContext(ctx, "SELECT COUNT(*) FROM resource_safety_settlements WHERE attempt_id=?", attempt).Scan(&count) == nil && count == 1
			})
			var raw, state, observed string
			must(t, db.QueryRowContext(ctx, `SELECT CAST(t.result_body AS CHAR),r.state,CAST(e.body AS CHAR)
 FROM execution_reports t JOIN execution_safety_evidence e USING (attempt_id)
 JOIN environment_resources r ON r.id=? WHERE t.attempt_id=?`, resource, attempt).Scan(&raw, &state, &observed))
			var result journal.ExecutionResult
			var safe journal.SafetyEvidence
			must(t, json.Unmarshal([]byte(raw), &result))
			must(t, json.Unmarshal([]byte(observed), &safe))
			report["result"], report["state"], report["safety"] = result, state, safe
			if crossing && (safe.Observation == nil || safe.Observation.ObservedUS <= f.firstUS.Load()+f.confirmedInitial.Load()*1000) {
				t.Fatal("真实进程观察时间未跨首次权威租约", report)
			}
			if state != "AVAILABLE" || safe.Observation == nil || !safe.Observation.GroupGone {
				t.Fatal(state, observed)
			}
			if f.kind == "recover" {
				if _, err := os.Stat(filepath.Join(work, "completed")); err != nil || result.Outcome != "SUCCESS" ||
					!f.databasePause.Load() || f.renewals.Load() < 6 || f.unknownCommitMS.Load() == 0 || f.recoveredMS.Load() == 0 {
					t.Fatal(raw, err, f.renewals.Load(), f.unknownCommitMS.Load(), f.recoveredMS.Load())
				}
			} else {
				marker, err := os.Stat(filepath.Join(work, "term"))
				must(t, err)
				report["term_us"] = marker.ModTime().UnixMicro()
				if f.unknownCommitMS.Load() == 0 || f.recoveredMS.Load() != 0 ||
					result.Outcome != "CANCELLED" || !safe.Observation.TermSent ||
					marker.ModTime().After(time.UnixMicro(f.firstUS.Load()).Add(time.Duration(f.confirmedInitial.Load())*time.Millisecond)) {
					t.Fatal(raw, observed, report)
				}
			}
		}
		wait(t, ctx, 5*time.Second, groupGone)
		report["process_group_gone"] = true
		report["renew_rpcs"], report["unknown_commit_remaining_ms"], report["confirmed_recovery_ms"], report["mysql_paused"] =
			f.renewals.Load(), f.unknownCommitMS.Load(), f.recoveredMS.Load(), f.databasePause.Load()
		report["confirmed_renewal_rpcs"] = f.recoveryCount.Load()
		if ops {
			wp2OpsSnapshot(t, ctx, dir, "diag-attempt-"+f.kind, fmt.Sprintf("attempt?id=%d", attempt))
			wp2OpsSnapshot(t, ctx, dir, "diag-resource-"+f.kind, fmt.Sprintf("resource?id=%d", resource))
			wp2OpsSnapshot(t, ctx, dir, "diag-session-"+f.kind, "session?id="+id)
		}
		evidence(t, dir, "lease-"+f.kind, report)
		if long && (f.confirmedInitial.Load() < 800000 || f.recoveryCount.Load() < 2) {
			t.Fatal("默认租约或多轮确认不足", report)
		}
	}
}
