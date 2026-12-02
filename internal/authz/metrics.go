package authz

import "github.com/prometheus/client_golang/prometheus"

// Collector exposes the OpenFGA decision cache as Prometheus metrics. The
// counters are process-local and reset on restart, which is why they are
// emitted as counters rather than durable business totals.
func (a *OpenFGA) Collector() prometheus.Collector {
	return &cacheCollector{authz: a}
}

type cacheCollector struct {
	authz *OpenFGA

	hits      *prometheus.Desc
	misses    *prometheus.Desc
	denyHits  *prometheus.Desc
	entries   *prometheus.Desc
	evictions *prometheus.Desc
}

func (c *cacheCollector) Describe(ch chan<- *prometheus.Desc) {
	if c.hits == nil {
		c.init()
	}
	ch <- c.hits
	ch <- c.misses
	ch <- c.denyHits
	ch <- c.entries
	ch <- c.evictions
}

func (c *cacheCollector) Collect(ch chan<- prometheus.Metric) {
	if c.hits == nil {
		c.init()
	}
	if c.authz == nil {
		return
	}
	stats := c.authz.CacheStats()
	ch <- prometheus.MustNewConstMetric(c.hits, prometheus.CounterValue, float64(stats.Hits))
	ch <- prometheus.MustNewConstMetric(c.misses, prometheus.CounterValue, float64(stats.Misses))
	ch <- prometheus.MustNewConstMetric(c.denyHits, prometheus.CounterValue, float64(stats.DenyHits))
	ch <- prometheus.MustNewConstMetric(c.entries, prometheus.GaugeValue, float64(stats.Entries))
	ch <- prometheus.MustNewConstMetric(c.evictions, prometheus.CounterValue, float64(stats.Evictions))
}

func (c *cacheCollector) init() {
	c.hits = prometheus.NewDesc("nonoka_openfga_cache_hits_total", "OpenFGA cache hits.", nil, nil)
	c.misses = prometheus.NewDesc("nonoka_openfga_cache_misses_total", "OpenFGA cache misses.", nil, nil)
	c.denyHits = prometheus.NewDesc("nonoka_openfga_cache_deny_hits_total", "OpenFGA cached denials served.", nil, nil)
	c.entries = prometheus.NewDesc("nonoka_openfga_cache_entries", "OpenFGA cache entries.", nil, nil)
	c.evictions = prometheus.NewDesc("nonoka_openfga_cache_evictions_total", "OpenFGA cache size evictions.", nil, nil)
}
