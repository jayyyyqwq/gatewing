// Package metrics is a small metrics registry that renders the Prometheus text
// exposition format. It has counters, histograms and gauges read on demand, and
// no dependencies.
package metrics

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// Counter only goes up.
type Counter struct{ v atomic.Int64 }

func (c *Counter) Inc()         { c.v.Add(1) }
func (c *Counter) Add(n int64)  { c.v.Add(n) }
func (c *Counter) Value() int64 { return c.v.Load() }

// Histogram counts observations into fixed buckets.
type Histogram struct {
	bounds  []float64
	buckets []atomic.Int64 // len(bounds)+1; the last is the overflow bucket
	count   atomic.Int64
	sumBits atomic.Uint64
}

// Observe records one value.
func (h *Histogram) Observe(v float64) {
	i := sort.SearchFloat64s(h.bounds, v) // first bound >= v: a bucket includes its upper bound
	h.buckets[i].Add(1)
	h.count.Add(1)
	for {
		old := h.sumBits.Load()
		if h.sumBits.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+v)) {
			return
		}
	}
}

type series struct {
	name   string
	help   string
	typ    string // counter, gauge, histogram
	labels string // rendered {k="v",...} or ""
	pairs  [][2]string

	counter *Counter
	hist    *Histogram
	gauge   func() float64
}

// Registry holds every series. It is safe for concurrent use.
type Registry struct {
	mu     sync.Mutex
	series map[string]*series // keyed by name + labels
}

// New returns an empty registry.
func New() *Registry { return &Registry{series: map[string]*series{}} }

func labelPairs(kv []string) [][2]string {
	pairs := make([][2]string, 0, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		pairs = append(pairs, [2]string{kv[i], kv[i+1]})
	}
	return pairs
}

func renderLabels(pairs [][2]string, extra ...[2]string) string {
	all := append(append([][2]string(nil), pairs...), extra...)
	if len(all) == 0 {
		return ""
	}
	parts := make([]string, len(all))
	for i, p := range all {
		parts[i] = p[0] + `="` + escape(p[1]) + `"`
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func escape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

func (r *Registry) get(name, help, typ string, kv []string, build func(*series)) *series {
	pairs := labelPairs(kv)
	labels := renderLabels(pairs)
	key := name + labels

	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.series[key]; ok {
		return s
	}
	s := &series{name: name, help: help, typ: typ, labels: labels, pairs: pairs}
	build(s)
	r.series[key] = s
	return s
}

// Counter returns the counter for name and labels (key, value, key, value...),
// creating it on first use.
func (r *Registry) Counter(name, help string, labels ...string) *Counter {
	return r.get(name, help, "counter", labels, func(s *series) { s.counter = &Counter{} }).counter
}

// Histogram returns the histogram for name and labels. bounds must be sorted.
func (r *Registry) Histogram(name, help string, bounds []float64, labels ...string) *Histogram {
	return r.get(name, help, "histogram", labels, func(s *series) {
		s.hist = &Histogram{bounds: bounds, buckets: make([]atomic.Int64, len(bounds)+1)}
	}).hist
}

// GaugeFunc registers a value that is read each time the metrics are rendered.
func (r *Registry) GaugeFunc(name, help string, f func() float64, labels ...string) {
	r.get(name, help, "gauge", labels, func(s *series) { s.gauge = f })
}

// Remove deletes the series with this name and labels, if it exists. A backend
// that is taken out of the configuration should stop being reported, or its last
// values would sit in the output for ever.
func (r *Registry) Remove(name string, labels ...string) {
	key := name + renderLabels(labelPairs(labels))
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.series, key)
}

// WriteTo renders every series in Prometheus text format, sorted by name and
// labels so that the output is stable.
func (r *Registry) WriteTo(w io.Writer) (int64, error) {
	r.mu.Lock()
	all := make([]*series, 0, len(r.series))
	for _, s := range r.series {
		all = append(all, s)
	}
	r.mu.Unlock()
	sort.Slice(all, func(i, j int) bool {
		if all[i].name != all[j].name {
			return all[i].name < all[j].name
		}
		return all[i].labels < all[j].labels
	})

	var b strings.Builder
	lastName := ""
	for _, s := range all {
		if s.name != lastName {
			fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n", s.name, s.help, s.name, s.typ)
			lastName = s.name
		}
		switch s.typ {
		case "counter":
			fmt.Fprintf(&b, "%s%s %d\n", s.name, s.labels, s.counter.Value())
		case "gauge":
			fmt.Fprintf(&b, "%s%s %s\n", s.name, s.labels, formatFloat(s.gauge()))
		case "histogram":
			cumulative := int64(0)
			for i, bound := range s.hist.bounds {
				cumulative += s.hist.buckets[i].Load()
				fmt.Fprintf(&b, "%s_bucket%s %d\n", s.name, renderLabels(s.pairs, [2]string{"le", formatFloat(bound)}), cumulative)
			}
			cumulative += s.hist.buckets[len(s.hist.bounds)].Load()
			fmt.Fprintf(&b, "%s_bucket%s %d\n", s.name, renderLabels(s.pairs, [2]string{"le", "+Inf"}), cumulative)
			fmt.Fprintf(&b, "%s_sum%s %s\n", s.name, s.labels, formatFloat(math.Float64frombits(s.hist.sumBits.Load())))
			fmt.Fprintf(&b, "%s_count%s %d\n", s.name, s.labels, s.hist.count.Load())
		}
	}
	n, err := io.WriteString(w, b.String())
	return int64(n), err
}

func formatFloat(f float64) string { return strconv.FormatFloat(f, 'g', -1, 64) }
