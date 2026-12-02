// Package dbpool exposes database/sql connection-pool statistics as
// Prometheus metrics.
//
// It is intentionally not wired into any command or service. Callers that own
// a *sql.DB (the gateway, msgworker, agent-worker or bot-worker composition
// root) can register a collector into the Prometheus registry that serves
// their /metrics endpoint:
//
//	if err := dbpool.RegisterPoolMetrics(reg, sqlDB, "gateway"); err != nil {
//		return err
//	}
//
// The constructor and registration helper are nil-safe so optional metrics
// wiring does not change an application's startup behaviour. A collector with
// a nil *sql.DB describes its metrics but emits no samples.
package dbpool

import (
	"database/sql"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	namespace = "nonoka"
	subsystem = "db_pool"
)

var (
	descMaxOpen = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "max_open_connections"),
		"Maximum number of open connections allowed by the database/sql pool.",
		[]string{"service"}, nil,
	)
	descOpen = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "open_connections"),
		"Number of established connections, both in use and idle.",
		[]string{"service"}, nil,
	)
	descInUse = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "in_use_connections"),
		"Number of connections currently in use.",
		[]string{"service"}, nil,
	)
	descIdle = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "idle_connections"),
		"Number of idle connections.",
		[]string{"service"}, nil,
	)
	descWaitCount = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "wait_count_total"),
		"Total number of times a caller waited for a connection.",
		[]string{"service"}, nil,
	)
	descWaitDuration = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, subsystem, "wait_duration_seconds_total"),
		"Total time callers spent waiting for a connection.",
		[]string{"service"}, nil,
	)
)

// PoolCollector collects sql.DBStats for one process-local connection pool.
// The service label distinguishes the gateway, msgworker and worker pools when
// they are scraped through a shared registry.
type PoolCollector struct {
	db      *sql.DB
	service string
}

// NewPoolCollector returns a collector for db. The service label defaults to
// "unknown" when service is empty. The collector is safe to use when db is nil:
// Describe still advertises the metric family and Collect emits no samples.
func NewPoolCollector(db *sql.DB, service string) *PoolCollector {
	service = strings.TrimSpace(service)
	if service == "" {
		service = "unknown"
	}
	return &PoolCollector{db: db, service: service}
}

// Describe implements prometheus.Collector.
func (c *PoolCollector) Describe(ch chan<- *prometheus.Desc) {
	if c == nil {
		return
	}
	ch <- descMaxOpen
	ch <- descOpen
	ch <- descInUse
	ch <- descIdle
	ch <- descWaitCount
	ch <- descWaitDuration
}

// Collect implements prometheus.Collector.
func (c *PoolCollector) Collect(ch chan<- prometheus.Metric) {
	if c == nil || c.db == nil {
		return
	}

	stats := c.db.Stats()
	ch <- prometheus.MustNewConstMetric(descMaxOpen, prometheus.GaugeValue, float64(stats.MaxOpenConnections), c.service)
	ch <- prometheus.MustNewConstMetric(descOpen, prometheus.GaugeValue, float64(stats.OpenConnections), c.service)
	ch <- prometheus.MustNewConstMetric(descInUse, prometheus.GaugeValue, float64(stats.InUse), c.service)
	ch <- prometheus.MustNewConstMetric(descIdle, prometheus.GaugeValue, float64(stats.Idle), c.service)
	ch <- prometheus.MustNewConstMetric(descWaitCount, prometheus.CounterValue, float64(stats.WaitCount), c.service)
	ch <- prometheus.MustNewConstMetric(descWaitDuration, prometheus.CounterValue, stats.WaitDuration.Seconds(), c.service)
}

// RegisterPoolMetrics registers a PoolCollector for db with service into reg.
// It is nil-safe: a nil registerer or a nil *sql.DB is a no-op and returns nil.
// Registering the same service twice in one registry returns
// prometheus.AlreadyRegisteredError.
func RegisterPoolMetrics(reg prometheus.Registerer, db *sql.DB, service string) error {
	if reg == nil || db == nil {
		return nil
	}
	return reg.Register(NewPoolCollector(db, service))
}
