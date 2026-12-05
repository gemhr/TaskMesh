package observability

import (
	"context"
	"database/sql"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// TrackPool 从 database/sql 内存状态读取，不执行 SQL。
func (m *Metrics) TrackPool(name string, db *sql.DB) func() {
	if m == nil {
		return func() {}
	}
	f := []struct {
		name, help string
		kind       prometheus.ValueType
		value      func(sql.DBStats) float64
	}{
		{"max_open", "Configured maximum connections.", prometheus.GaugeValue, func(s sql.DBStats) float64 { return float64(s.MaxOpenConnections) }},
		{"open", "Open connections.", prometheus.GaugeValue, func(s sql.DBStats) float64 { return float64(s.OpenConnections) }},
		{"in_use", "Connections in use.", prometheus.GaugeValue, func(s sql.DBStats) float64 { return float64(s.InUse) }},
		{"idle", "Idle connections.", prometheus.GaugeValue, func(s sql.DBStats) float64 { return float64(s.Idle) }},
		{"wait_total", "Waits for a connection.", prometheus.CounterValue, func(s sql.DBStats) float64 { return float64(s.WaitCount) }},
		{"wait_seconds_total", "Time waiting for connections.", prometheus.CounterValue, func(s sql.DBStats) float64 { return s.WaitDuration.Seconds() }},
		{"max_idle_closed_total", "Connections closed above maximum idle.", prometheus.CounterValue, func(s sql.DBStats) float64 { return float64(s.MaxIdleClosed) }},
		{"max_idle_time_closed_total", "Connections closed after idle timeout.", prometheus.CounterValue, func(s sql.DBStats) float64 { return float64(s.MaxIdleTimeClosed) }},
		{"max_lifetime_closed_total", "Connections closed after maximum lifetime.", prometheus.CounterValue, func(s sql.DBStats) float64 { return float64(s.MaxLifetimeClosed) }},
	}
	p := &poolCollector{db: db}
	for _, x := range f {
		p.desc = append(p.desc, prometheus.NewDesc("taskmesh_db_pool_"+x.name, x.help, nil, prometheus.Labels{"pool": name}))
		p.value = append(p.value, x.value)
		p.kind = append(p.kind, x.kind)
	}
	if err := m.reg.Register(p); err != nil {
		return func() {}
	}
	return func() { m.reg.Unregister(p) }
}

type poolCollector struct {
	db    *sql.DB
	desc  []*prometheus.Desc
	kind  []prometheus.ValueType
	value []func(sql.DBStats) float64
}

func (p *poolCollector) Describe(out chan<- *prometheus.Desc) {
	for _, d := range p.desc {
		out <- d
	}
}
func (p *poolCollector) Collect(out chan<- prometheus.Metric) {
	stats := p.db.Stats()
	for i, d := range p.desc {
		out <- prometheus.MustNewConstMetric(d, p.kind[i], p.value[i](stats))
	}
}

type sample struct {
	at     time.Time
	ok     bool
	values []float64
}

type sampleCollector struct {
	current                     atomic.Pointer[sample]
	value, timestamp, ok, fresh *prometheus.Desc
	keys                        []string
	maxAge                      time.Duration
}

func (p *sampleCollector) Describe(out chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{p.value, p.timestamp, p.ok, p.fresh} {
		out <- d
	}
}

func (p *sampleCollector) Collect(out chan<- prometheus.Metric) {
	s := p.current.Load()
	var at, ok, fresh float64
	if s != nil {
		if s.ok {
			ok = 1
		}
		if !s.at.IsZero() {
			at = float64(s.at.Unix())
			if time.Since(s.at) <= p.maxAge {
				fresh = 1
			}
			for i, k := range p.keys {
				out <- prometheus.MustNewConstMetric(p.value, prometheus.GaugeValue, s.values[i], k)
			}
		}
	}
	out <- prometheus.MustNewConstMetric(p.timestamp, prometheus.GaugeValue, at)
	out <- prometheus.MustNewConstMetric(p.ok, prometheus.GaugeValue, ok)
	out <- prometheus.MustNewConstMetric(p.fresh, prometheus.GaugeValue, fresh)
}

// Sample 一个后台循环独占读任务。失败保留上一快照，第一份成功前不暴露业务水位。
func (m *Metrics) Sample(ctx context.Context, name string, keys []string, interval, timeout time.Duration, read func(context.Context) ([]float64, error)) func() {
	if m == nil {
		return func() {}
	}
	labels := prometheus.Labels{"source": name}
	p := &sampleCollector{keys: keys, maxAge: 3 * interval,
		value:     prometheus.NewDesc("taskmesh_sample_value", "Last successful bounded sample. Check freshness before use.", []string{"kind"}, labels),
		timestamp: prometheus.NewDesc("taskmesh_sample_last_success_timestamp_seconds", "Unix time of last successful sample, zero before success.", nil, labels),
		ok:        prometheus.NewDesc("taskmesh_sample_ok", "Latest sampling attempt succeeded.", nil, labels),
		fresh:     prometheus.NewDesc("taskmesh_sample_fresh", "A successful sample exists within three sampling intervals.", nil, labels)}
	if err := m.reg.Register(p); err != nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for ctx.Err() == nil {
			call, stop := context.WithTimeout(ctx, timeout)
			end := m.Start("sample_" + name)
			values, err := read(call)
			stop()
			if err == nil && len(values) == len(keys) {
				p.current.Store(&sample{at: time.Now(), ok: true, values: values})
				end("ok")
			} else {
				next := sample{}
				if previous := p.current.Load(); previous != nil {
					next = *previous
					next.ok = false
				}
				p.current.Store(&next)
				end("error")
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return func() { cancel(); <-done; m.reg.Unregister(p) }
}
