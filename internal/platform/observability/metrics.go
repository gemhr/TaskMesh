package observability

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	reg             *prometheus.Registry
	requests        *prometheus.CounterVec
	requestDuration *prometheus.HistogramVec
	inflight        *prometheus.GaugeVec
	events          *prometheus.CounterVec
	duration        *prometheus.HistogramVec
	gauge           *prometheus.GaugeVec
	schedulerWait   *prometheus.HistogramVec
}

var requestBuckets = []float64{.0005, .001, .002, .004, .008, .016, .032, .060, .1, .25, .5, 1, 2.5, 5}
var workBuckets = []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 15, 60}

func New() *Metrics {
	m := &Metrics{
		reg:             prometheus.NewRegistry(),
		requests:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "taskmesh_requests_total", Help: "Requests completed, including unsuccessful attempts."}, []string{"transport", "operation", "code", "outcome"}),
		requestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "taskmesh_request_duration_seconds", Help: "Elapsed request time by outcome, including admission.", Buckets: requestBuckets}, []string{"transport", "operation", "outcome"}),
		inflight:        prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "taskmesh_inflight_requests", Help: "Requests currently being served or attempted."}, []string{"transport", "operation"}),
		events:          prometheus.NewCounterVec(prometheus.CounterOpts{Name: "taskmesh_events_total", Help: "Events, each counted at its named operation and outcome."}, []string{"operation", "outcome"}),
		duration:        prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "taskmesh_operation_duration_seconds", Help: "Elapsed time for the named application operation.", Buckets: workBuckets}, []string{"operation", "outcome"}),
		schedulerWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "taskmesh_scheduler_wait_seconds",
			Help: "First resource wait to committed allocation.", Buckets: []float64{.01, .1, 1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600, 7200, 21600, 86400, 259200, 604800}}, []string{"source", "priority"}),
		gauge: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "taskmesh_work", Help: "Current process-local capacity or active work."}, []string{"operation"}),
	}
	m.reg.MustRegister(m.requests, m.requestDuration, m.inflight, m.events, m.duration, m.gauge, m.schedulerWait, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

type contextKey struct{}

func WithMetrics(ctx context.Context, m *Metrics) context.Context {
	return context.WithValue(ctx, contextKey{}, m)
}

func From(ctx context.Context) *Metrics {
	m, _ := ctx.Value(contextKey{}).(*Metrics)
	return m
}

// Event 必须使用调用点定义的有限操作和结果标签。
func (m *Metrics) Event(operation, outcome string, n int) {
	if m != nil && n >= 0 {
		m.events.WithLabelValues(operation, outcome).Add(float64(n))
	}
}

func (m *Metrics) Start(operation string) func(string) {
	if m == nil {
		return func(string) {}
	}
	at := time.Now()
	return func(outcome string) {
		m.Observe(operation, outcome, time.Since(at))
	}
}

// Observe 记录具有可验证开始与结束边界的操作。
func (m *Metrics) Observe(operation, outcome string, elapsed time.Duration) {
	if m == nil {
		return
	}
	m.Event(operation, outcome, 1)
	m.duration.WithLabelValues(operation, outcome).Observe(elapsed.Seconds())
}

func (m *Metrics) Set(operation string, value int) {
	if m != nil {
		m.gauge.WithLabelValues(operation).Set(float64(value))
	}
}

func (m *Metrics) Active(operation string) func() {
	if m == nil {
		return func() {}
	}
	g := m.gauge.WithLabelValues(operation)
	g.Inc()
	return g.Dec
}

func (m *Metrics) TrackGate(name string, gate chan struct{}) {
	if m == nil {
		return
	}
	for _, pair := range []struct {
		state string
		value func() float64
	}{{"used", func() float64 { return float64(len(gate)) }}, {"capacity", func() float64 { return float64(cap(gate)) }}} {
		_ = m.reg.Register(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "taskmesh_admission_slots", Help: "Admission queue or execution slots, used or configured capacity.", ConstLabels: prometheus.Labels{"gate": name, "state": pair.state}}, pair.value))
	}
}

func (m *Metrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{MaxRequestsInFlight: 2, Timeout: 3 * time.Second}))
	return mux
}

// Listen 失败只记录日志。业务启动和运行独立于指标监听。
func (m *Metrics) Listen(address string, log *slog.Logger) func() {
	if m == nil || address == "" {
		return func() {}
	}
	ln, err := net.Listen("tcp", address)
	if err != nil {
		log.Warn("metrics_listen_failed", "address", address, "error", err)
		return func() {}
	}
	server := &http.Server{Handler: m.Handler(), ReadHeaderTimeout: 2 * time.Second, WriteTimeout: 4 * time.Second, IdleTimeout: 10 * time.Second}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := server.Serve(ln); err != http.ErrServerClosed {
			log.Warn("metrics_serve_failed", "error", err)
		}
	}()
	log.Info("metrics_listening", "address", ln.Addr().String())
	return func() { _ = server.Close(); <-done }
}

// Configure 同时关闭热路径指标、采样及监听。测试可显式创建独立 Registry。
func Configure(ctx context.Context, log *slog.Logger) (context.Context, func()) {
	if os.Getenv("TASKMESH_METRICS_ADDR") == "" {
		return ctx, func() {}
	}
	m := New()
	return WithMetrics(ctx, m), m.Listen(os.Getenv("TASKMESH_METRICS_ADDR"), log)
}

// SchedulerWait 记录具有权威首次等待时间的分配，覆盖跨小时及跨日的排队。
func (m *Metrics) SchedulerWait(source, priority string, elapsed time.Duration) {
	if m != nil {
		m.schedulerWait.WithLabelValues(source, priority).Observe(elapsed.Seconds())
	}
}
