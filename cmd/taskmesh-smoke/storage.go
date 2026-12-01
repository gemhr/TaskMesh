package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"

	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"github.com/gemhr/TaskMesh/internal/platform/mysql/mysqlquery"
	driver "github.com/go-sql-driver/mysql"
)

const payload = "taskmesh-wp2"

func mysqlSmoke(ctx context.Context, id string, before bool) error {
	cfg, err := mysql.FromEnv()
	if err != nil {
		return err
	}
	db, err := mysql.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	if before {
		var version, engine, isolation string
		var flush, logBin, syncBin int
		err := db.QueryRowContext(ctx, `SELECT @@version, ENGINE, @@innodb_flush_log_at_trx_commit,
		    @@log_bin, @@sync_binlog, @@transaction_isolation FROM information_schema.tables
		    WHERE table_schema = DATABASE() AND table_name = 'wp2_smoke_record'`).Scan(&version, &engine, &flush, &logBin, &syncBin, &isolation)
		if err != nil {
			return fmt.Errorf("read MySQL migration/settings: %w", err)
		}
		fmt.Printf("MySQL version=%s engine=%s innodb_flush_log_at_trx_commit=%d log_bin=%d sync_binlog=%d transaction_isolation=%s\n", version, engine, flush, logBin, syncBin, isolation)
		if engine != "InnoDB" || flush != 1 || logBin != 1 || syncBin != 1 || isolation != "REPEATABLE-READ" {
			return errors.New("unexpected MySQL settings")
		}
		for _, suffix := range []string{"-commit", "-rollback"} {
			err := insertMySQL(ctx, db, id+suffix, suffix == "-commit")
			if err != nil {
				return err
			}
		}
	}
	// 第二个池保证读取发生在独立于写入事务的物理连接上。
	reader, err := mysql.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer reader.Close()
	q := mysqlquery.New(reader)
	row, err := q.GetSmokeRecord(ctx, id+"-commit")
	if err != nil {
		return fmt.Errorf("read committed MySQL row: %w", err)
	}
	if row.ID != id+"-commit" || !bytes.Equal(row.Payload, []byte(payload)) {
		return errors.New("MySQL committed row mismatch")
	}
	if _, err := q.GetSmokeRecord(ctx, id+"-rollback"); !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("expected rolled-back row to be absent: %v", err)
	}
	if before {
		err := q.InsertSmokeRecord(ctx, mysqlquery.InsertSmokeRecordParams{ID: id + "-commit", Payload: []byte(payload)})
		var duplicate *driver.MySQLError
		if !errors.As(err, &duplicate) || duplicate.Number != 1062 {
			return fmt.Errorf("expected duplicate-key error 1062: %v", err)
		}
		fmt.Println("MySQL duplicate key rejected with 1062")
	}
	fmt.Printf("MySQL before_restart=%t id=%s commit=visible rollback=absent\n", before, id)
	return nil
}

func insertMySQL(ctx context.Context, db *sql.DB, id string, commit bool) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := mysqlquery.New(db).WithTx(tx).InsertSmokeRecord(ctx, mysqlquery.InsertSmokeRecordParams{ID: id, Payload: []byte(payload)}); err != nil {
		return err
	}
	if commit {
		return tx.Commit()
	}
	return tx.Rollback()
}

func journalSmoke(ctx context.Context, id string, before bool) error {
	path := os.Getenv("TASKMESH_JOURNAL_PATH")
	if path == "" {
		return errors.New("TASKMESH_JOURNAL_PATH is required")
	}
	if before {
		if err := seedJournal(ctx, path, id); err != nil {
			return err
		}
	}
	db, err := journal.Open(ctx, path)
	if err != nil {
		return err
	}
	defer db.Close()
	mode, sync, err := journal.Settings(ctx, db)
	if err != nil {
		return err
	}
	if mode != "wal" || sync != 2 {
		return fmt.Errorf("unexpected SQLite settings %s/%d", mode, sync)
	}
	var got, version string
	if err := db.QueryRowContext(ctx, "SELECT sqlite_version()").Scan(&version); err != nil {
		return err
	}
	if err := db.QueryRowContext(ctx, "SELECT payload FROM wp2_journal_probe WHERE id = ?", id+"-commit").Scan(&got); err != nil {
		return err
	}
	if got != payload {
		return errors.New("SQLite committed row mismatch")
	}
	if err := db.QueryRowContext(ctx, "SELECT payload FROM wp2_journal_probe WHERE id = ?", id+"-rollback").Scan(&got); !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("expected rolled-back SQLite row to be absent: %v", err)
	}
	fmt.Printf("SQLite version=%s journal_mode=%s synchronous=%d uid=%d before_restart=%t id=%s commit=visible rollback=absent\n", version, mode, sync, os.Getuid(), before, id)
	if os.Getuid() == 0 {
		return errors.New("SQLite volume smoke must run unprivileged")
	}
	return nil
}

func seedJournal(ctx context.Context, path, id string) error {
	db, err := journal.Open(ctx, path)
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "INSERT INTO wp2_journal_probe (id,payload) VALUES (?,?)", id+"-commit", payload); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	rollback, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollback.Rollback()
	if _, err = rollback.ExecContext(ctx, "INSERT INTO wp2_journal_probe (id,payload) VALUES (?,?)", id+"-rollback", payload); err != nil {
		return err
	}
	return rollback.Rollback()
}
