package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"time"

	driver "github.com/go-sql-driver/mysql"
)

type Config struct {
	Addr, User, Password, Database string
	MaxOpen, MaxIdle               int
	Lifetime, Timeout              time.Duration
	InterpolateParams              bool
}

func FromEnv() (Config, error) {
	cfg := Config{
		Addr: os.Getenv("TASKMESH_MYSQL_ADDR"), User: os.Getenv("TASKMESH_MYSQL_USER"),
		Password: os.Getenv("TASKMESH_MYSQL_PASSWORD"), Database: os.Getenv("TASKMESH_MYSQL_DATABASE"),
		MaxOpen: 8, MaxIdle: 4, Lifetime: 5 * time.Minute, Timeout: 3 * time.Second,
	}
	if cfg.Addr == "" || cfg.User == "" || cfg.Password == "" || cfg.Database == "" {
		return Config{}, fmt.Errorf("TASKMESH_MYSQL_ADDR, TASKMESH_MYSQL_USER, TASKMESH_MYSQL_PASSWORD and TASKMESH_MYSQL_DATABASE are required")
	}
	for key, target := range map[string]*int{"TASKMESH_MYSQL_MAX_OPEN": &cfg.MaxOpen, "TASKMESH_MYSQL_MAX_IDLE": &cfg.MaxIdle} {
		if value, ok := os.LookupEnv(key); ok {
			n, err := strconv.Atoi(value)
			if err != nil || n < 0 {
				return Config{}, fmt.Errorf("%s must be a non-negative integer", key)
			}
			*target = n
		}
	}
	if cfg.MaxOpen < 1 || cfg.MaxIdle > cfg.MaxOpen {
		return Config{}, fmt.Errorf("MySQL pool requires 1 <= max open and 0 <= max idle <= max open")
	}
	for key, target := range map[string]*time.Duration{"TASKMESH_MYSQL_LIFETIME": &cfg.Lifetime, "TASKMESH_MYSQL_TIMEOUT": &cfg.Timeout} {
		if value, ok := os.LookupEnv(key); ok {
			d, err := time.ParseDuration(value)
			if err != nil || d <= 0 {
				return Config{}, fmt.Errorf("%s must be a positive duration", key)
			}
			*target = d
		}
	}
	return cfg, nil
}

func Open(ctx context.Context, cfg Config) (*sql.DB, error) {
	db, err := Pool(cfg)
	if err != nil {
		return nil, err
	}
	if err = Ping(ctx, db, cfg.Timeout); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping MySQL: %w", err)
	}
	return db, nil
}

// Pool configures a lazy pool for optional components.
func Pool(cfg Config) (*sql.DB, error) {
	dsn := driver.NewConfig()
	dsn.Net, dsn.Addr = "tcp", cfg.Addr
	dsn.User, dsn.Passwd, dsn.DBName = cfg.User, cfg.Password, cfg.Database
	dsn.Timeout, dsn.ReadTimeout, dsn.WriteTimeout = cfg.Timeout, cfg.Timeout, cfg.Timeout
	if cfg.InterpolateParams {
		dsn.InterpolateParams = true
		if err := dsn.Apply(driver.Charset("utf8mb4", "utf8mb4_0900_ai_ci")); err != nil {
			return nil, err
		}
	}
	connector, err := driver.NewConnector(dsn)
	if err != nil {
		return nil, fmt.Errorf("configure MySQL: %w", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(cfg.MaxOpen)
	db.SetMaxIdleConns(cfg.MaxIdle)
	db.SetConnMaxLifetime(cfg.Lifetime)
	return db, nil
}

func Ping(ctx context.Context, db *sql.DB, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return db.PingContext(ctx)
}
