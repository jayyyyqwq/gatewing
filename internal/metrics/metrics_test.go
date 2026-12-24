package metrics

import (
	"bytes"
	"strings"
	"sync"
	"testing"
)

func render(t *testing.T, r *Registry) string {
	t.Helper()
	var b bytes.Buffer
	if _, err := r.WriteTo(&b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func TestCounterRendering(t *testing.T) {
	r := New()
	c := r.Counter("requests_total", "Requests served.", "code", "200")
	c.Inc()
	c.Add(4)
	r.Counter("requests_total", "Requests served.", "code", "502").Inc()

	got := render(t, r)
	for _, want := range []string{
		"# HELP requests_total Requests served.\n",
		"# TYPE requests_total counter\n",
		"requests_total{code=\"200\"} 5\n",
		"requests_total{code=\"502\"} 1\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if strings.Count(got, "# TYPE requests_total") != 1 {
		t.Errorf("TYPE must appear once per metric:\n%s", got)
	}
}

func TestSameNameAndLabelsReturnTheSameCounter(t *testing.T) {
	r := New()
	a := r.Counter("c", "h", "k", "v")
	b := r.Counter("c", "h", "k", "v")
	a.Inc()
	if b.Value() != 1 {
		t.Fatal("two lookups of one series returned different counters")
	}
}

func TestLabelValuesAreEscaped(t *testing.T) {
	r := New()
	r.Counter("c", "h", "path", "a\"b\\c\nd").Inc()
	got := render(t, r)
	if !strings.Contains(got, `c{path="a\"b\\c\nd"} 1`) {
		t.Fatalf("label not escaped:\n%s", got)
	}
}

func TestRemoveDeletesOnlyThatSeries(t *testing.T) {
	r := New()
	r.GaugeFunc("up", "h", func() float64 { return 1 }, "backend", "a")
	r.GaugeFunc("up", "h", func() float64 { return 1 }, "backend", "b")
	r.Remove("up", "backend", "a")
	r.Remove("up", "backend", "never-existed") // harmless
	got := render(t, r)
	if strings.Contains(got, `backend="a"`) || !strings.Contains(got, `backend="b"`) {
		t.Fatalf("got:\n%s", got)
	}
}

func TestUnlabelledCounter(t *testing.T) {
	r := New()
	r.Counter("plain_total", "h").Add(3)
	if got := render(t, r); !strings.Contains(got, "plain_total 3\n") {
		t.Fatalf("got:\n%s", got)
	}
}

func TestGaugeIsReadWhenRendered(t *testing.T) {
	r := New()
	v := 7.0
	r.GaugeFunc("inflight", "In flight.", func() float64 { return v }, "backend", "a")
	if got := render(t, r); !strings.Contains(got, "# TYPE inflight gauge\n") || !strings.Contains(got, "inflight{backend=\"a\"} 7\n") {
		t.Fatalf("got:\n%s", got)
	}
	v = 9
	if got := render(t, r); !strings.Contains(got, "inflight{backend=\"a\"} 9\n") {
		t.Fatalf("gauge not re-read:\n%s", got)
	}
}

func TestHistogramIsCumulative(t *testing.T) {
	r := New()
	h := r.Histogram("latency_seconds", "Latency.", []float64{0.1, 1})
	for _, v := range []float64{0.05, 0.1, 0.5, 2, 3} {
		h.Observe(v)
	}
	got := render(t, r)
	for _, want := range []string{
		"# TYPE latency_seconds histogram\n",
		"latency_seconds_bucket{le=\"0.1\"} 2\n", // 0.05 and 0.1 (a bucket includes its upper bound)
		"latency_seconds_bucket{le=\"1\"} 3\n",
		"latency_seconds_bucket{le=\"+Inf\"} 5\n",
		"latency_seconds_sum 5.65\n",
		"latency_seconds_count 5\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
}

func TestHistogramWithLabels(t *testing.T) {
	r := New()
	r.Histogram("d", "h", []float64{1}, "route", "x").Observe(0.5)
	got := render(t, r)
	if !strings.Contains(got, `d_bucket{route="x",le="1"} 1`) || !strings.Contains(got, `d_count{route="x"} 1`) {
		t.Fatalf("got:\n%s", got)
	}
}

func TestOutputIsSortedAndStable(t *testing.T) {
	r := New()
	r.Counter("b_total", "h").Inc()
	r.Counter("a_total", "h", "x", "2").Inc()
	r.Counter("a_total", "h", "x", "1").Inc()
	first := render(t, r)
	if first != render(t, r) {
		t.Fatal("output changed between renders")
	}
	if strings.Index(first, "a_total{x=\"1\"}") > strings.Index(first, "a_total{x=\"2\"}") ||
		strings.Index(first, "a_total") > strings.Index(first, "b_total") {
		t.Fatalf("not sorted:\n%s", first)
	}
}

func TestConcurrentUpdatesAreExact(t *testing.T) {
	r := New()
	c := r.Counter("c", "h")
	h := r.Histogram("h", "h", []float64{10})
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				c.Inc()
				h.Observe(1)
				r.Counter("dyn", "h", "g", "x").Inc() // concurrent registration of one series
			}
		}()
	}
	wg.Wait()
	if c.Value() != 32000 {
		t.Fatalf("counter %d", c.Value())
	}
	got := render(t, r)
	if !strings.Contains(got, "h_count 32000\n") || !strings.Contains(got, "h_sum 32000\n") || !strings.Contains(got, "dyn{g=\"x\"} 32000\n") {
		t.Fatalf("got:\n%s", got)
	}
}
