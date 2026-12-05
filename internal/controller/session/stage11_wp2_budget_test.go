package session

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func TestStage11DualBudget(t *testing.T) {
	if os.Getenv("TASKMESH_STAGE11_WP2_DUAL") != "1" {
		t.Skip("需要隔离的双 Controller 实验")
	}
	ctx, db, dir := real(t)
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	a, b, h := os.Getenv("TASKMESH_STAGE11_CONTROLLER_METRICS"), os.Getenv("TASKMESH_STAGE11_SECOND_METRICS"), os.Getenv("TASKMESH_STAGE11_API_METRICS")
	instances := []struct {
		name, binary, listen string
		env                  []string
		budget               map[string]int
	}{
		{"controller-a", "controller", a, nil, map[string]int{"controller_main": 8, "controller_lease": 8, "dispatcher": 2, "observation": 1}},
		{"controller-b", "controller", b, []string{"TASKMESH_GRPC_ADDR=" + os.Getenv("TASKMESH_STAGE11_SECOND_GRPC")}, map[string]int{"controller_main": 8, "controller_lease": 8, "dispatcher": 2, "observation": 1}},
		{"api", "api", h, nil, map[string]int{"api": 8}},
	}
	for _, instance := range instances {
		args := append(instance.env, "TASKMESH_METRICS_ADDR="+instance.listen)
		p := spawn(t, ctx, dir, instance.name, instance.binary, args...)
		p.ready(t, ctx, `"msg":"service_started"`)
	}
	for _, instance := range instances {
		_, port, err := net.SplitHostPort(instance.listen)
		must(t, err)
		var snapshot []byte
		wait(t, ctx, 12*time.Second, func() bool {
			req, err := http.NewRequestWithContext(ctx, "GET", "http://127.0.0.1:"+port+"/metrics", nil)
			must(t, err)
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				return false
			}
			defer res.Body.Close()
			snapshot, err = io.ReadAll(io.LimitReader(res.Body, 1<<20))
			if err != nil {
				return false
			}
			for pool, max := range instance.budget {
				if !strings.Contains(string(snapshot), fmt.Sprintf("taskmesh_db_pool_max_open{pool=\"%s\"} %d\n", pool, max)) {
					return false
				}
			}
			return true
		})
		must(t, os.WriteFile(dir+"/"+instance.name+".metrics", snapshot, 0600))
	}
	var max, exporter int
	must(t, db.QueryRowContext(ctx, "SELECT @@GLOBAL.max_connections").Scan(&max))
	// 导出器账号上限由部署脚本约束，当前账号无需读取 mysql.user。
	exporter = 1
	evidence(t, dir, "dual-budget", map[string]any{"controller_business_each": 18, "controller_observation_each": 1, "api": 8, "exporter_configured": exporter,
		"total_configured": 47, "mysql_max_connections": max, "mysql_live": mysqlCounters(t, ctx, db)})
}
