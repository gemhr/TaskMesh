package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync/atomic"

	"github.com/gemhr/TaskMesh/internal/config"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
	"github.com/gin-gonic/gin"
)

func Run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	gin.SetMode(gin.ReleaseMode)
	m := observability.From(ctx)
	var ready atomic.Bool
	scope := "http"
	var ping func(context.Context) error
	var query *aggregation.Query
	var stops *jobstop.Service
	var opsDB *sql.DB
	opsToken := os.Getenv("TASKMESH_OPS_READ_TOKEN")
	stopToken := os.Getenv("TASKMESH_JOB_STOP_TOKEN")
	token := os.Getenv("TASKMESH_JOB_READ_TOKEN")
	submitToken := os.Getenv("TASKMESH_SHARED_SUBMIT_TOKEN")
	if submitToken != "" && (len(submitToken) < 32 || submitToken == token || submitToken == opsToken || submitToken == stopToken) {
		return errors.New("TASKMESH_SHARED_SUBMIT_TOKEN requires an independent token of at least 32 bytes")
	}
	if token != "" && len(token) < 32 {
		return errors.New("TASKMESH_JOB_READ_TOKEN requires at least 32 bytes")
	}
	if stopToken != "" && (len(stopToken) < 32 || stopToken == token) {
		return errors.New("TASKMESH_JOB_STOP_TOKEN requires an independent token of at least 32 bytes")
	}
	if opsToken != "" && (len(opsToken) < 32 || opsToken == token || opsToken == stopToken) {
		return errors.New("TASKMESH_OPS_READ_TOKEN requires an independent token of at least 32 bytes")
	}
	if os.Getenv("TASKMESH_MYSQL_ADDR") != "" {
		mysqlCfg, err := mysql.FromEnv()
		if err != nil {
			return err
		}
		db, err := mysql.Open(ctx, mysqlCfg)
		if err != nil {
			return err
		}
		defer db.Close()
		defer m.TrackPool("api", db)()
		opsDB = db
		if token != "" {
			query = aggregation.New(db)
		}
		if stopToken != "" {
			stops = jobstop.New(db)
		}
		scope = "http+mysql"
		ping = func(ctx context.Context) error { return mysql.Ping(ctx, db, mysqlCfg.Timeout) }
	}
	var middleware []gin.HandlerFunc
	if m != nil {
		middleware = append(middleware, m.HTTP())
	}
	router := routes(&ready, log, scope, ping, middleware...)
	if opsDB != nil && submitToken != "" {
		sharedJobRoute(router, generation.New(opsDB), submitToken)
	}
	if query != nil {
		jobRoutes(router, query, token)
		ciAdmission(router, opsDB, os.Getenv("TASKMESH_CI_OPERATOR"), os.Getenv("TASKMESH_CI_OPERATOR_TOKEN"))
	}
	if stops != nil {
		stopRoute(router, stops, stopToken)
	}
	if opsDB != nil && opsToken != "" {
		operationsRoute(router, sqlOpsReader{opsDB}, opsToken)
	}
	server := &http.Server{
		Handler:           router,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
	}
	listener, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.Addr, err)
	}
	done := make(chan error, 1)
	ready.Store(true)
	go func() {
		done <- server.Serve(listener)
	}()
	log.Info("service_started", "address", listener.Addr().String())

	select {
	case err := <-done:
		return fmt.Errorf("serve HTTP: %w", err)
	case <-ctx.Done():
		ready.Store(false)
		log.Info("service_stopping")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shutdown HTTP: %w", errors.Join(err, server.Close()))
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve HTTP: %w", err)
		}
		return nil
	}
}

func routes(ready *atomic.Bool, log *slog.Logger, scope string, ping func(context.Context) error, middleware ...gin.HandlerFunc) *gin.Engine {
	router := gin.New()
	router.Use(middleware...)
	router.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, recovered any) {
		log.Error("http_panic", "error", recovered)
		c.AbortWithStatus(http.StatusInternalServerError)
	}))
	router.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "alive"})
	})
	router.GET("/readyz", func(c *gin.Context) {
		if !ready.Load() || (ping != nil && ping(c.Request.Context()) != nil) {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not_ready", "scope": scope})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ready", "scope": scope})
	})
	return router
}
