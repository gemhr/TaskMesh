package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"github.com/gemhr/TaskMesh/internal/platform/mysql/mysqlquery"
)

type input struct {
	Body    string
	Command struct {
		Unit     string `json:"execution_unit_id"`
		Attempt  string `json:"attempt_id"`
		Message  string `json:"message_id"`
		Executor string `json:"executor_id"`
		Manifest string `json:"manifest_id"`
		Digest   string `json:"plan_digest"`
		Kind     string `json:"command_kind"`
		Epoch    int64  `json:"executor_session_epoch"`
	} `json:"-"`
}

type result struct {
	ServerCounters   map[string]int64 `json:"mysql_session_delta,omitempty"`
	LastCommitNS     int64            `json:"last_commit_ns"`
	Status           string           `json:"status"`
	Error            string           `json:"error,omitempty"`
	FailedID         string           `json:"failed_id,omitempty"`
	Prepared         int              `json:"input"`
	SQL              int              `json:"insert_sql_attempts"`
	Commits          int              `json:"commits"`
	Attempts         int              `json:"attempts"`
	Confirmed        int              `json:"confirmed"`
	Nack             int              `json:"nack"`
	Returned         int              `json:"return"`
	Timeout          int              `json:"timeout"`
	Unknown          int              `json:"unknown"`
	ConnectionErrors int              `json:"connection_errors"`
	DBNS             int64            `json:"db_ns"`
	MQNS             int64            `json:"mq_ns"`
	WallNS           int64            `json:"wall_ns"`
	EndUnixNS        int64            `json:"end_unix_ns"`
	BeginUnixNS      int64            `json:"begin_unix_ns"`
	DBSamples        []int64          `json:"db_samples_ns"`
	MQSamples        []int64          `json:"mq_samples_ns"`
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: taskmesh-benchmark INPUT RESULT")
		os.Exit(2)
	}
	r := result{Status: "FAILED"}
	err := run(context.Background(), os.Args[1], &r)
	if err != nil {
		r.Error = err.Error()
	} else {
		r.Status = "PRODUCED"
	}
	data, encodeErr := json.Marshal(r)
	if encodeErr == nil {
		encodeErr = os.WriteFile(os.Args[2], data, 0600)
	}
	if err != nil || encodeErr != nil {
		slog.Error("benchmark_failed", "error", errors.Join(err, encodeErr))
		os.Exit(1)
	}
}

func readInput(path string) ([]input, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	scan := bufio.NewScanner(file)
	var records []input
	for scan.Scan() {
		var row input
		if err := json.Unmarshal(scan.Bytes(), &row); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(row.Body), &row.Command); err != nil {
			return nil, err
		}
		records = append(records, row)
	}
	return records, scan.Err()
}

func run(ctx context.Context, path string, r *result) (runErr error) {
	rows, err := readInput(path)
	if err != nil {
		return err
	}
	r.Prepared = len(rows)
	cfg, err := mysql.FromEnv()
	if err != nil {
		return err
	}
	cfg.MaxOpen, cfg.MaxIdle, cfg.Lifetime = 1, 1, 0
	db, err := mysql.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	check, cancel := context.WithTimeout(ctx, cfg.Timeout)
	_, err = conn.ExecContext(check, "SET SESSION autocommit = 1")
	cancel()
	if err != nil {
		return err
	}
	mq, err := broker.Dial(ctx, 5*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = mq.CloseDeadline(time.Now().Add(3 * time.Second)) }()
	ch, err := mq.Channel()
	if err != nil {
		return err
	}
	pub, err := broker.NewPublisher(ch)
	if err != nil {
		return err
	}
	before, err := sessionCounters(ctx, conn, cfg.Timeout)
	if err != nil {
		return err
	}
	r.DBSamples, r.MQSamples = make([]int64, 0, len(rows)), make([]int64, 0, len(rows))
	start := time.Now()
	r.BeginUnixNS = start.UnixNano()
	defer func() {
		end := time.Now()
		r.WallNS, r.EndUnixNS = end.Sub(start).Nanoseconds(), end.UnixNano()
		after, err := sessionCounters(ctx, conn, cfg.Timeout)
		if err != nil {
			runErr = errors.Join(runErr, err)
			return
		}
		for key, value := range before {
			after[key] -= value
		}
		r.ServerCounters = after
	}()
	for _, row := range rows {
		dbStart := time.Now()
		txCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
		err := persist(txCtx, conn, row, r)
		cancel()
		dbNS := time.Since(dbStart).Nanoseconds()
		r.DBNS += dbNS
		r.DBSamples = append(r.DBSamples, dbNS)
		if err != nil {
			r.FailedID = row.Command.Unit
			return err
		}
		r.Commits++
		r.LastCommitNS = time.Since(start).Nanoseconds()
		mqStart := time.Now()
		r.Attempts++
		out, err := pub.Publish(ctx, row.Command.Executor, row.Command.Message, []byte(row.Body))
		mqNS := time.Since(mqStart).Nanoseconds()
		r.MQNS += mqNS
		r.MQSamples = append(r.MQSamples, mqNS)
		if err != nil {
			r.FailedID = row.Command.Message
			if out.Confirmed && !out.Ack {
				r.Nack++
			}
			if out.Return != nil {
				r.Returned++
			}
			if errors.Is(err, broker.ErrUnknown) {
				r.Unknown++
				if errors.Is(err, context.DeadlineExceeded) {
					r.Timeout++
				} else if mq.IsClosed() || ch.IsClosed() {
					r.ConnectionErrors++
				}
			}
			return err
		}
		r.Confirmed++
	}
	return nil
}

func persist(ctx context.Context, conn *sql.Conn, row input, r *result) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback()
	q := mysqlquery.New(tx)
	c := row.Command
	r.SQL++
	if err := q.InsertBenchUnit(ctx, mysqlquery.InsertBenchUnitParams{ID: c.Unit, ManifestID: c.Manifest, PlanDigest: c.Digest}); err != nil {
		return err
	}
	r.SQL++
	if err := q.InsertBenchAttempt(ctx, mysqlquery.InsertBenchAttemptParams{ID: c.Attempt, UnitID: c.Unit, AttemptNo: 1, ExecutorID: c.Executor, SessionEpoch: c.Epoch}); err != nil {
		return err
	}
	r.SQL++
	if err := q.InsertBenchCommand(ctx, mysqlquery.InsertBenchCommandParams{MessageID: c.Message, AttemptID: c.Attempt, CommandKind: c.Kind, Envelope: []byte(row.Body)}); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit outcome unknown: %w", err)
	}
	return nil
}

func sessionCounters(ctx context.Context, conn *sql.Conn, timeout time.Duration) (map[string]int64, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	rows, err := conn.QueryContext(ctx, "SHOW SESSION STATUS WHERE Variable_name IN ('Com_begin','Com_insert','Com_commit','Com_stmt_prepare','Com_stmt_execute','Com_stmt_close')")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counters := make(map[string]int64)
	for rows.Next() {
		var key string
		var value int64
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		counters[key] = value
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(counters) != 6 {
		return nil, errors.New("incomplete MySQL session counters")
	}
	return counters, nil
}
