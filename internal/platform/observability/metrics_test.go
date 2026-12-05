package observability

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func testScrape(m *Metrics) string {
	response := httptest.NewRecorder()
	m.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	return response.Body.String()
}

func requireText(t *testing.T, text string, expected ...string) {
	t.Helper()
	for _, value := range expected {
		if !strings.Contains(text, value) {
			t.Errorf("指标缺少 %s", value)
		}
	}
}

func TestRuntimeRequestAndPoolMetrics(t *testing.T) {
	m := New()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Use(m.HTTP())
	engine.GET("/jobs/:id", func(c *gin.Context) { c.Status(200) })
	for _, name := range []string{"/jobs/first-id", "/jobs/second-id", "/third-private-path"} {
		engine.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", name, nil))
	}
	active := make(chan struct{}, 2)
	active <- struct{}{}
	m.TrackGate("renew_wait", active)
	m.TrackGate("renew_wait", active)
	first, second := new(sql.DB), new(sql.DB)
	first.SetMaxOpenConns(8)
	second.SetMaxOpenConns(2)
	stopPool := m.TrackPool("main", first)
	defer m.TrackPool("lease", second)()
	_, err := m.Unary(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/test/Heartbeat"}, func(ctx context.Context, _ any) (any, error) {
		requireText(t, testScrape(m), `taskmesh_inflight_requests{operation="Heartbeat",transport="grpc_server"} 1`)
		return nil, status.Error(codes.ResourceExhausted, "executor lease admission timed out")
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
	m.Event("test_restart", "ok", 2)
	initial := testScrape(m)
	requireText(t, initial,
		`taskmesh_requests_total{code="200",operation="/jobs/:id",outcome="ok",transport="http"} 2`,
		`taskmesh_requests_total{code="ResourceExhausted",operation="Heartbeat",outcome="wait_timeout",transport="grpc_server"} 1`,
		`taskmesh_request_duration_seconds_count{operation="Heartbeat",outcome="wait_timeout",transport="grpc_server"} 1`,
		`taskmesh_inflight_requests{operation="Heartbeat",transport="grpc_server"} 0`,
		`taskmesh_admission_slots{gate="renew_wait",state="used"} 1`,
		`taskmesh_db_pool_max_open{pool="main"} 8`,
		`taskmesh_db_pool_max_open{pool="lease"} 2`,
		`taskmesh_events_total{operation="test_restart",outcome="ok"} 2`)
	for _, secret := range []string{"first-id", "second-id", "third-private-path"} {
		if strings.Contains(initial, secret) {
			t.Errorf("泄露原始路径 %s", secret)
		}
	}
	stopPool()
	if strings.Contains(testScrape(m), `pool="main"`) {
		t.Fatal("关闭的连接池仍在导出")
	}
	if strings.Contains(testScrape(New()), "test_restart") {
		t.Fatal("注册表共享了前一实例的状态")
	}
}

func TestSampleFailureFreshnessAndShutdown(t *testing.T) {
	m := New()
	var mode atomic.Int32
	closed := false
	stop := m.Sample(t.Context(), "fixture", []string{"count"}, 25*time.Millisecond, 5*time.Millisecond, func(ctx context.Context) ([]float64, error) {
		switch mode.Load() {
		case 1:
			return []float64{7}, nil
		case 2:
			<-ctx.Done()
			return nil, ctx.Err()
		case 3:
			return []float64{3}, nil
		default:
			return nil, errors.New("sample failure")
		}
	})
	defer func() {
		if !closed {
			stop()
		}
	}()
	get := func(want ...string) string {
		t.Helper()
		until := time.Now().Add(1500 * time.Millisecond)
		for time.Now().Before(until) {
			text := testScrape(m)
			found := true
			for _, value := range want {
				found = found && strings.Contains(text, value)
			}
			if found {
				return text
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("快照未达到 %v", want)
		return ""
	}
	if strings.Contains(get(`taskmesh_sample_ok{source="fixture"} 0`), "taskmesh_sample_value{kind=") {
		t.Fatal("无样本时不应导出零")
	}
	mode.Store(1)
	get(`taskmesh_sample_ok{source="fixture"} 1`, `taskmesh_sample_value{kind="count",source="fixture"} 7`)
	mode.Store(2)
	get(`taskmesh_sample_ok{source="fixture"} 0`, `taskmesh_sample_fresh{source="fixture"} 0`, `taskmesh_sample_value{kind="count",source="fixture"} 7`)
	mode.Store(3)
	get(`taskmesh_sample_fresh{source="fixture"} 1`, `taskmesh_sample_value{kind="count",source="fixture"} 3`)
	stop()
	closed = true
	if strings.Contains(testScrape(m), "taskmesh_sample_ok") {
		t.Fatal("采样循环关闭后应注销采集器")
	}
	t.Setenv("TASKMESH_METRICS_ADDR", "")
	ctx, done := Configure(t.Context(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer done()
	if From(ctx) != nil {
		t.Fatal("关闭时不应创建 Registry")
	}
}
