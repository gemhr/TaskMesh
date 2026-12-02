package journal

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"

	_ "modernc.org/sqlite"
)

func Open(ctx context.Context, path string) (*sql.DB, error) {
	db, err := openDB(ctx, path, 3000)
	if err != nil {
		return nil, err
	}
	if _, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS wp2_journal_probe (id TEXT PRIMARY KEY, payload TEXT NOT NULL)`); err != nil {
		db.Close()
		return nil, fmt.Errorf("initialize SQLite journal: %w", err)
	}
	return db, nil
}

func openDB(ctx context.Context, path string, busy int) (*sql.DB, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return nil, err
	}
	uri := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	if filepath.VolumeName(path) != "" {
		uri.Path = "/" + uri.Path
	}
	params := url.Values{"_pragma": {"journal_mode(WAL)", "synchronous(FULL)", "busy_timeout(" + strconv.Itoa(busy) + ")", "wal_autocheckpoint(1000)", "foreign_keys(ON)"}}
	uri.RawQuery = params.Encode()
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("initialize SQLite journal: %w", err)
	}
	return db, nil
}

func Settings(ctx context.Context, db *sql.DB) (string, int, error) {
	var mode string
	var synchronous int
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return "", 0, err
	}
	err := db.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&synchronous)
	return mode, synchronous, err
}
