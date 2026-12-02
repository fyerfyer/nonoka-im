package dbpool

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// fakeConnector and fakeConn let the test use a real *sql.DB and the real
// database/sql pool accounting without a database server or a new dependency.
type fakeConnector struct{}

func (fakeConnector) Connect(context.Context) (driver.Conn, error) { return fakeConn{}, nil }
func (fakeConnector) Driver() driver.Driver                        { return fakeDriver{} }

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) { return fakeConn{}, nil }

type fakeConn struct{}

func (fakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("fake driver does not support prepared statements")
}
func (fakeConn) Close() error { return nil }
func (fakeConn) Begin() (driver.Tx, error) {
	return nil, errors.New("fake driver does not support transactions")
}

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db := sql.OpenDB(fakeConnector{})
	db.SetMaxOpenConns(7)
	db.SetMaxIdleConns(2)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func expectedMetrics(open, inUse, idle int) string {
	return fmt.Sprintf(`# HELP nonoka_db_pool_idle_connections Number of idle connections.
# TYPE nonoka_db_pool_idle_connections gauge
nonoka_db_pool_idle_connections{service="gateway"} %d
# HELP nonoka_db_pool_in_use_connections Number of connections currently in use.
# TYPE nonoka_db_pool_in_use_connections gauge
nonoka_db_pool_in_use_connections{service="gateway"} %d
# HELP nonoka_db_pool_max_open_connections Maximum number of open connections allowed by the database/sql pool.
# TYPE nonoka_db_pool_max_open_connections gauge
nonoka_db_pool_max_open_connections{service="gateway"} 7
# HELP nonoka_db_pool_open_connections Number of established connections, both in use and idle.
# TYPE nonoka_db_pool_open_connections gauge
nonoka_db_pool_open_connections{service="gateway"} %d
# HELP nonoka_db_pool_wait_count_total Total number of times a caller waited for a connection.
# TYPE nonoka_db_pool_wait_count_total counter
nonoka_db_pool_wait_count_total{service="gateway"} 0
# HELP nonoka_db_pool_wait_duration_seconds_total Total time callers spent waiting for a connection.
# TYPE nonoka_db_pool_wait_duration_seconds_total counter
nonoka_db_pool_wait_duration_seconds_total{service="gateway"} 0
`, idle, inUse, open)
}

func TestPoolCollectorTracksStats(t *testing.T) {
	db := openTestDB(t)
	collector := NewPoolCollector(db, "gateway")

	if err := testutil.CollectAndCompare(collector, strings.NewReader(expectedMetrics(0, 0, 0))); err != nil {
		t.Fatalf("initial stats mismatch: %v", err)
	}

	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("acquire connection: %v", err)
	}
	if err := testutil.CollectAndCompare(collector, strings.NewReader(expectedMetrics(1, 1, 0))); err != nil {
		t.Fatalf("in-use stats mismatch: %v", err)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("release connection: %v", err)
	}
	if err := testutil.CollectAndCompare(collector, strings.NewReader(expectedMetrics(1, 0, 1))); err != nil {
		t.Fatalf("idle stats mismatch: %v", err)
	}
}

func TestRegisterPoolMetrics(t *testing.T) {
	db := openTestDB(t)
	reg := prometheus.NewRegistry()
	if err := RegisterPoolMetrics(reg, db, "msgworker"); err != nil {
		t.Fatalf("register: %v", err)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	if len(families) != 6 {
		t.Fatalf("got %d metric families, want 6", len(families))
	}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			labels := metric.GetLabel()
			if len(labels) != 1 || labels[0].GetName() != "service" || labels[0].GetValue() != "msgworker" {
				t.Fatalf("unexpected labels on %s: %v", family.GetName(), labels)
			}
		}
	}
}

func TestRegisterPoolMetricsNilSafe(t *testing.T) {
	if err := RegisterPoolMetrics(nil, nil, "gateway"); err != nil {
		t.Fatalf("nil registerer and db: %v", err)
	}

	reg := prometheus.NewRegistry()
	if err := RegisterPoolMetrics(reg, nil, "gateway"); err != nil {
		t.Fatalf("nil db: %v", err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	if len(families) != 0 {
		t.Fatalf("nil db emitted %d metric families, want 0", len(families))
	}

	// A nil collector is also safe to describe and collect.
	var collector *PoolCollector
	collector.Describe(make(chan *prometheus.Desc))
	collector.Collect(make(chan prometheus.Metric))

	// Empty service names use a bounded label value.
	db := openTestDB(t)
	reg = prometheus.NewRegistry()
	if err := RegisterPoolMetrics(reg, db, "  "); err != nil {
		t.Fatalf("register empty service: %v", err)
	}
	families, err = reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	if len(families) == 0 {
		t.Fatal("expected metrics for empty service name")
	}
	if got := families[0].GetMetric()[0].GetLabel()[0].GetValue(); got != "unknown" {
		t.Fatalf("empty service label = %q, want unknown", got)
	}
}

func TestRegisterPoolMetricsDuplicate(t *testing.T) {
	db := openTestDB(t)
	reg := prometheus.NewRegistry()
	if err := RegisterPoolMetrics(reg, db, "gateway"); err != nil {
		t.Fatalf("first register: %v", err)
	}
	err := RegisterPoolMetrics(reg, db, "gateway")
	if err == nil {
		t.Fatal("second register succeeded, want AlreadyRegisteredError")
	}
	var already prometheus.AlreadyRegisteredError
	if !errors.As(err, &already) {
		t.Fatalf("second register error = %T %v, want AlreadyRegisteredError", err, err)
	}
}
