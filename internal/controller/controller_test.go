package controller

import (
	"os"
	"testing"
)

func TestControllerMySQLProtocol(t *testing.T) {
	t.Setenv("TASKMESH_MYSQL_ADDR", "127.0.0.1:3306")
	t.Setenv("TASKMESH_MYSQL_USER", "fixture")
	t.Setenv("TASKMESH_MYSQL_PASSWORD", "fixture")
	t.Setenv("TASKMESH_MYSQL_DATABASE", "fixture")
	t.Setenv("TASKMESH_MYSQL_MAX_OPEN", "8")
	t.Setenv("TASKMESH_MYSQL_MAX_IDLE", "4")
	t.Setenv("TASKMESH_MYSQL_TIMEOUT", "3s")
	t.Setenv("TASKMESH_MYSQL_LIFETIME", "5m")
	if err := os.Unsetenv("TASKMESH_MYSQL_MAX_IDLE"); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"", "1", "0"} {
		t.Setenv("TASKMESH_CONTROLLER_MYSQL_INTERPOLATE", mode)
		cfg, err := controllerMySQLConfig()
		if err != nil || cfg.InterpolateParams != (mode != "0") || cfg.MaxOpen != 8 || cfg.MaxIdle != 8 {
			t.Fatalf("mode=%q interpolate=%t max_open=%d max_idle=%d err=%v", mode, cfg.InterpolateParams, cfg.MaxOpen, cfg.MaxIdle, err)
		}
	}
	t.Setenv("TASKMESH_MYSQL_MAX_IDLE", "4")
	if cfg, err := controllerMySQLConfig(); err != nil || cfg.MaxIdle != 4 {
		t.Fatal("应保留显式 MaxIdle 覆盖", cfg.MaxIdle, err)
	}
	t.Setenv("TASKMESH_CONTROLLER_MYSQL_INTERPOLATE", "unknown")
	if _, err := controllerMySQLConfig(); err == nil {
		t.Fatal("应拒绝未知客户端协议")
	}
}
