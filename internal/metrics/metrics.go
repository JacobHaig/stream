// Package metrics is a small metrics library: counters, gauges and
// histograms with fixed buckets, each with a fixed set of label names, and
// the Prometheus text exposition format (version 0.0.4), written by hand
// because the module uses the standard library only.
//
//	reg := metrics.NewRegistry()
//	rows := reg.Counter("stream_rows_total", "Rows written.", "pipeline", "table")
//	rows.With("shop", "orders").Add(12)
//	reg.WriteText(w)
//
// All types are safe for concurrent use. Families are written in name
// order and series in label order, so the output is stable.
package metrics

import (
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// Registry holds metric families.
type Registry struct {
	mu       sync.Mutex
	families map[string]family
	collect  []func()
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{families: map[string]family{}} }

// family is one metric name with its series.
type family interface {
	write(b *strings.Builder)
}

// OnCollect registers f to run before each WriteText, to refresh gauges
// whose values are read from elsewhere.
func (r *Registry) OnCollect(f func()) {
	r.mu.Lock()
	r.collect = append(r.collect, f)
	r.mu.Unlock()
}

func (r *Registry) register(name string, f family) {
	if !validName(name) {
		panic(fmt.Sprintf("metrics: invalid metric name %q", name))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.families[name]; ok {
		panic(fmt.Sprintf("metrics: %s registered twice", name))
	}
	r.families[name] = f
}

// WriteText writes every family in the Prometheus text format.
func (r *Registry) WriteText(w io.Writer) error {
	r.mu.Lock()
	collect := slices.Clone(r.collect)
	r.mu.Unlock()
	for _, f := range collect {
		f()
	}
	r.mu.Lock()
	names := make([]string, 0, len(r.families))
	for n := range r.families {
		names = append(names, n)
	}
	fams := make([]family, 0, len(names))
	slices.Sort(names)
	for _, n := range names {
		fams = append(fams, r.families[n])
	}
	r.mu.Unlock()
	var b strings.Builder
	for _, f := range fams {
		f.write(&b)
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// ContentType is the Content-Type of WriteText's output.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// vec is the part shared by the labeled families.
type vec[T any] struct {
	name, help, typ string
	labels          []string
	mu              sync.Mutex
	series          map[string]*seriesOf[T]
	newT            func() *T
}

type seriesOf[T any] struct {
	values []string
	v      *T
}

func newVec[T any](name, help, typ string, labels []string, newT func() *T) *vec[T] {
	for _, l := range labels {
		if !validLabel(l) {
			panic(fmt.Sprintf("metrics: %s: invalid label name %q", name, l))
		}
	}
	return &vec[T]{name: name, help: help, typ: typ, labels: slices.Clone(labels), series: map[string]*seriesOf[T]{}, newT: newT}
}

func (v *vec[T]) with(values []string) *T {
	if len(values) != len(v.labels) {
		panic(fmt.Sprintf("metrics: %s: got %d label values, want %d", v.name, len(values), len(v.labels)))
	}
	key := strings.Join(values, "\xff")
	v.mu.Lock()
	defer v.mu.Unlock()
	s, ok := v.series[key]
	if !ok {
		s = &seriesOf[T]{values: slices.Clone(values), v: v.newT()}
		v.series[key] = s
	}
	return s.v
}

func (v *vec[T]) delete(values []string) {
	v.mu.Lock()
	delete(v.series, strings.Join(values, "\xff"))
	v.mu.Unlock()
}

func (v *vec[T]) reset() {
	v.mu.Lock()
	clear(v.series)
	v.mu.Unlock()
}

// sorted returns the series in label-value order.
func (v *vec[T]) sorted() []*seriesOf[T] {
	v.mu.Lock()
	out := make([]*seriesOf[T], 0, len(v.series))
	for _, s := range v.series {
		out = append(out, s)
	}
	v.mu.Unlock()
	slices.SortFunc(out, func(a, b *seriesOf[T]) int { return slices.Compare(a.values, b.values) })
	return out
}

func (v *vec[T]) header(b *strings.Builder) {
	b.WriteString("# HELP ")
	b.WriteString(v.name)
	b.WriteByte(' ')
	b.WriteString(escapeHelp(v.help))
	b.WriteString("\n# TYPE ")
	b.WriteString(v.name)
	b.WriteByte(' ')
	b.WriteString(v.typ)
	b.WriteByte('\n')
}

// sample writes one line: name{labels,extra} value.
func sample(b *strings.Builder, name string, labels, values []string, extraName, extraValue string, val float64) {
	b.WriteString(name)
	if len(labels) > 0 || extraName != "" {
		b.WriteByte('{')
		first := true
		for i, l := range labels {
			if !first {
				b.WriteByte(',')
			}
			first = false
			b.WriteString(l)
			b.WriteString(`="`)
			b.WriteString(escapeLabel(values[i]))
			b.WriteByte('"')
		}
		if extraName != "" {
			if !first {
				b.WriteByte(',')
			}
			b.WriteString(extraName)
			b.WriteString(`="`)
			b.WriteString(extraValue)
			b.WriteByte('"')
		}
		b.WriteByte('}')
	}
	b.WriteByte(' ')
	b.WriteString(FormatFloat(val))
	b.WriteByte('\n')
}

// FormatFloat formats a sample value as the text format wants it.
func FormatFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func escapeHelp(s string) string {
	return strings.NewReplacer(`\`, `\\`, "\n", `\n`).Replace(s)
}

func escapeLabel(s string) string {
	return strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`).Replace(s)
}

func validName(s string) bool {
	if s == "" {
		return false
	}
	for i, c := range s {
		ok := c == '_' || c == ':' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || i > 0 && c >= '0' && c <= '9'
		if !ok {
			return false
		}
	}
	return true
}

func validLabel(s string) bool {
	return validName(s) && !strings.Contains(s, ":") && !strings.HasPrefix(s, "__") && s != "le"
}

// atomicFloat is a float64 updated atomically.
type atomicFloat struct{ bits atomic.Uint64 }

func (f *atomicFloat) load() float64   { return math.Float64frombits(f.bits.Load()) }
func (f *atomicFloat) store(v float64) { f.bits.Store(math.Float64bits(v)) }
func (f *atomicFloat) add(d float64) {
	for {
		old := f.bits.Load()
		if f.bits.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+d)) {
			return
		}
	}
}

// Counter is a value that only goes up.
type Counter struct{ v atomicFloat }

// Inc adds 1.
func (c *Counter) Inc() { c.v.add(1) }

// Add adds d. It panics if d is negative.
func (c *Counter) Add(d float64) {
	if d < 0 {
		panic("metrics: counter decreased")
	}
	c.v.add(d)
}

// Value returns the current value.
func (c *Counter) Value() float64 { return c.v.load() }

// CounterVec is a counter family with labels.
type CounterVec struct{ v *vec[Counter] }

// Counter registers a counter family. Its name should end in _total.
func (r *Registry) Counter(name, help string, labels ...string) *CounterVec {
	c := &CounterVec{newVec(name, help, "counter", labels, func() *Counter { return new(Counter) })}
	r.register(name, c)
	return c
}

// With returns the counter for the label values, in label order.
func (c *CounterVec) With(values ...string) *Counter { return c.v.with(values) }

// Delete removes the series with the label values.
func (c *CounterVec) Delete(values ...string) { c.v.delete(values) }

func (c *CounterVec) write(b *strings.Builder) {
	c.v.header(b)
	for _, s := range c.v.sorted() {
		sample(b, c.v.name, c.v.labels, s.values, "", "", s.v.Value())
	}
}

// Gauge is a value that goes up and down.
type Gauge struct{ v atomicFloat }

// Set sets the value.
func (g *Gauge) Set(v float64) { g.v.store(v) }

// Add adds d (which may be negative).
func (g *Gauge) Add(d float64) { g.v.add(d) }

// Value returns the current value.
func (g *Gauge) Value() float64 { return g.v.load() }

// GaugeVec is a gauge family with labels.
type GaugeVec struct{ v *vec[Gauge] }

// Gauge registers a gauge family.
func (r *Registry) Gauge(name, help string, labels ...string) *GaugeVec {
	g := &GaugeVec{newVec(name, help, "gauge", labels, func() *Gauge { return new(Gauge) })}
	r.register(name, g)
	return g
}

// With returns the gauge for the label values, in label order.
func (g *GaugeVec) With(values ...string) *Gauge { return g.v.with(values) }

// Delete removes the series with the label values.
func (g *GaugeVec) Delete(values ...string) { g.v.delete(values) }

// Reset removes every series.
func (g *GaugeVec) Reset() { g.v.reset() }

func (g *GaugeVec) write(b *strings.Builder) {
	g.v.header(b)
	for _, s := range g.v.sorted() {
		sample(b, g.v.name, g.v.labels, s.values, "", "", s.v.Value())
	}
}

// funcFamily is a single unlabeled series whose value comes from a function.
type funcFamily struct {
	name, help, typ string
	f               func() float64
}

// GaugeFunc registers an unlabeled gauge whose value f returns at each
// write.
func (r *Registry) GaugeFunc(name, help string, f func() float64) {
	r.register(name, &funcFamily{name, help, "gauge", f})
}

// CounterFunc registers an unlabeled counter whose value f returns at each
// write.
func (r *Registry) CounterFunc(name, help string, f func() float64) {
	r.register(name, &funcFamily{name, help, "counter", f})
}

func (f *funcFamily) write(b *strings.Builder) {
	(&vec[int]{name: f.name, help: f.help, typ: f.typ}).header(b)
	sample(b, f.name, nil, nil, "", "", f.f())
}

// Histogram counts observations in fixed buckets.
type Histogram struct {
	upper  []float64 // bucket upper bounds, ascending, without +Inf
	mu     sync.Mutex
	counts []uint64 // per bucket (not cumulative), last is +Inf
	sum    float64
	count  uint64
}

// Observe records one value.
func (h *Histogram) Observe(v float64) {
	i, _ := slices.BinarySearch(h.upper, v) // first bound >= v
	h.mu.Lock()
	h.counts[i]++
	h.sum += v
	h.count++
	h.mu.Unlock()
}

// Count returns the number of observations.
func (h *Histogram) Count() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.count
}

// HistogramVec is a histogram family with labels.
type HistogramVec struct {
	v     *vec[Histogram]
	upper []float64
}

// DefBuckets are buckets for durations in seconds, from 5 ms to 10 min.
var DefBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}

// Histogram registers a histogram family with the given bucket upper
// bounds (ascending; +Inf is added).
func (r *Registry) Histogram(name, help string, buckets []float64, labels ...string) *HistogramVec {
	upper := slices.Clone(buckets)
	if !slices.IsSorted(upper) {
		panic(fmt.Sprintf("metrics: %s: buckets are not sorted", name))
	}
	if n := len(upper); n > 0 && math.IsInf(upper[n-1], 1) {
		upper = upper[:n-1]
	}
	h := &HistogramVec{upper: upper}
	h.v = newVec(name, help, "histogram", labels, func() *Histogram {
		return &Histogram{upper: upper, counts: make([]uint64, len(upper)+1)}
	})
	r.register(name, h)
	return h
}

// With returns the histogram for the label values, in label order.
func (h *HistogramVec) With(values ...string) *Histogram { return h.v.with(values) }

func (h *HistogramVec) write(b *strings.Builder) {
	h.v.header(b)
	for _, s := range h.v.sorted() {
		s.v.mu.Lock()
		counts, sum, count := slices.Clone(s.v.counts), s.v.sum, s.v.count
		s.v.mu.Unlock()
		var cum uint64
		for i, u := range h.upper {
			cum += counts[i]
			sample(b, h.v.name+"_bucket", h.v.labels, s.values, "le", FormatFloat(u), float64(cum))
		}
		sample(b, h.v.name+"_bucket", h.v.labels, s.values, "le", "+Inf", float64(count))
		sample(b, h.v.name+"_sum", h.v.labels, s.values, "", "", sum)
		sample(b, h.v.name+"_count", h.v.labels, s.values, "", "", float64(count))
	}
}
