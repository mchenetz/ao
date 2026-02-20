package orchestrator

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Metrics struct {
	requestsTotal uint64
	errorsTotal   uint64

	mu           sync.Mutex
	statusCounts map[string]uint64
	pathCounts   map[string]uint64
	pathLatency  map[string]uint64
	pathSamples  map[string]uint64
}

func NewMetrics() *Metrics {
	return &Metrics{
		statusCounts: map[string]uint64{},
		pathCounts:   map[string]uint64{},
		pathLatency:  map[string]uint64{},
		pathSamples:  map[string]uint64{},
	}
}

func (m *Metrics) Record(path string, status int, duration time.Duration) {
	atomic.AddUint64(&m.requestsTotal, 1)
	if status >= 400 {
		atomic.AddUint64(&m.errorsTotal, 1)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.statusCounts[fmt.Sprintf("%d", status)]++
	m.pathCounts[path]++
	m.pathLatency[path] += uint64(duration.Milliseconds())
	m.pathSamples[path]++
}

func (m *Metrics) PrometheusText() string {
	var b strings.Builder
	b.WriteString("# TYPE orchestrator_requests_total counter\n")
	b.WriteString(fmt.Sprintf("orchestrator_requests_total %d\n", atomic.LoadUint64(&m.requestsTotal)))
	b.WriteString("# TYPE orchestrator_errors_total counter\n")
	b.WriteString(fmt.Sprintf("orchestrator_errors_total %d\n", atomic.LoadUint64(&m.errorsTotal)))

	m.mu.Lock()
	defer m.mu.Unlock()

	statusKeys := make([]string, 0, len(m.statusCounts))
	for k := range m.statusCounts {
		statusKeys = append(statusKeys, k)
	}
	sort.Strings(statusKeys)
	for _, k := range statusKeys {
		b.WriteString(fmt.Sprintf("orchestrator_status_total{code=\"%s\"} %d\n", k, m.statusCounts[k]))
	}

	pathKeys := make([]string, 0, len(m.pathCounts))
	for k := range m.pathCounts {
		pathKeys = append(pathKeys, k)
	}
	sort.Strings(pathKeys)
	for _, k := range pathKeys {
		b.WriteString(fmt.Sprintf("orchestrator_path_total{path=\"%s\"} %d\n", k, m.pathCounts[k]))
		b.WriteString(fmt.Sprintf("orchestrator_path_latency_ms_sum{path=\"%s\"} %d\n", k, m.pathLatency[k]))
		b.WriteString(fmt.Sprintf("orchestrator_path_latency_ms_count{path=\"%s\"} %d\n", k, m.pathSamples[k]))
	}

	return b.String()
}
