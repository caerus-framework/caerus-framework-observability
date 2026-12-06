package cf_observability

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cf "github.com/caerus-framework/caerus-framework"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
)

// These tests pin down the locking contract of tracer provider replacement:
// building the new provider and flushing the replaced one talk to the OTLP
// collector, which is slow, and must never run under the mutex that /readyz,
// metrics scrapes, Address() and TracerProvider() take. Each test makes the
// collector slow on purpose with a gated fake OTLP server and then requires the
// readers to stay fast. Against an implementation that holds the mutex across
// the slow step the within() guard fails instead of the test hanging.
//
// OnConfigReload is called directly with an ObservabilityConfig, so the tests do
// not depend on the file watcher.

const (
	// readerBudget is how long a reader may take while a slow step is in flight.
	// It is far below the slow step and far above a mutex handoff.
	readerBudget = time.Second
	// reloadSource is the config source name the tests give the component.
	reloadSource = "obs"
	// testFlushBound is the lowered bound on flushing a replaced provider.
	testFlushBound = 300 * time.Millisecond
)

// within runs fn and fails the test if it does not finish inside d. The
// goroutine is left to finish on its own so a failure is reported, not a hang.
func within(t *testing.T, d time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not finish within %v: a reader is blocked behind a slow tracing step", what, d)
	}
}

// fakeCollector is a minimal OTLP/gRPC trace collector. A gated one holds every
// Export until open().
type fakeCollector struct {
	coltracepb.UnimplementedTraceServiceServer
	endpoint string
	gated    bool
	hits     chan struct{} // receives once per Export
	calls    atomic.Int64
	release  chan struct{}
	once     sync.Once
	srv      *grpc.Server
}

func newFakeCollector(t *testing.T, gated bool) *fakeCollector {
	t.Helper()
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	f := &fakeCollector{
		endpoint: "localhost:" + strconv.Itoa(ln.Addr().(*net.TCPAddr).Port),
		gated:    gated,
		hits:     make(chan struct{}, 64),
		release:  make(chan struct{}),
		srv:      grpc.NewServer(),
	}
	coltracepb.RegisterTraceServiceServer(f.srv, f)
	go func() { _ = f.srv.Serve(ln) }()
	t.Cleanup(func() {
		f.open() // let held exports finish so Stop does not wait on them
		f.srv.Stop()
	})
	return f
}

func (f *fakeCollector) Export(ctx context.Context, _ *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	f.calls.Add(1)
	select {
	case f.hits <- struct{}{}:
	default:
	}
	if f.gated {
		select {
		case <-f.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

// open lets held and future exports through.
func (f *fakeCollector) open() { f.once.Do(func() { close(f.release) }) }

func (f *fakeCollector) awaitExport(t *testing.T) {
	t.Helper()
	select {
	case <-f.hits:
	case <-time.After(10 * time.Second):
		t.Fatal("collector never received an export")
	}
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// newTracingComponent initializes an Observability that traces to first.
func newTracingComponent(t *testing.T, first *fakeCollector) *Observability {
	t.Helper()
	prevGlobal := otel.GetTracerProvider()
	prevBound := tracingShutdownTimeout
	tracingShutdownTimeout = testFlushBound
	t.Cleanup(func() {
		tracingShutdownTimeout = prevBound
		otel.SetTracerProvider(prevGlobal)
	})

	o := New(
		WithBind("localhost:0"), WithMetrics(false), WithLogger(discardLogger()),
		WithTracing(true), WithTraceEndpoint(first.endpoint), WithTraceInsecure(true),
		WithConfigSource(reloadSource),
	)
	if err := o.Init(context.Background(), cf.New()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = o.Shutdown(ctx)
	})
	if o.TracerProvider() == nil {
		t.Fatal("no tracer provider after Init")
	}
	return o
}

func tracingConfig(c *fakeCollector, ratio *float64) *ObservabilityConfig {
	return &ObservabilityConfig{
		Tracing:          boolPtr(true),
		TraceEndpoint:    c.endpoint,
		TraceInsecure:    true,
		TraceSampleRatio: ratio,
	}
}

// emitSpan queues one span on the live provider. The batch processor holds it
// until a flush, so a provider shutdown has to export it.
func emitSpan(o *Observability) {
	_, span := o.TracerProvider().Tracer("reload-test").Start(context.Background(), "op")
	span.End()
}

// readAll exercises every reader that takes the component mutex.
func readAll(t *testing.T, o *Observability) {
	t.Helper()
	within(t, readerBudget, "/readyz", func() {
		rec := httptest.NewRecorder()
		o.readinessHandler(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusOK {
			t.Errorf("/readyz = %d, want 200", rec.Code)
		}
	})
	within(t, readerBudget, "Address", func() { _ = o.Address() })
	within(t, readerBudget, "TracerProvider", func() { _ = o.TracerProvider() })
	within(t, readerBudget, "metrics logger lookup", func() { _ = collectLog(o) })
}

func runAsync(fn func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	return done
}

func awaitDone(t *testing.T, done <-chan struct{}, d time.Duration, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not finish within %v", what, d)
	}
}

func (o *Observability) currentEndpoint() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.traceEndpoint
}

// TestReplacedProviderFlushDoesNotBlockReaders is the core regression: the old
// collector is stuck, so flushing the replaced provider is slow. /readyz,
// scrapes and accessors must keep answering meanwhile, and the new provider must
// already be live.
func TestReplacedProviderFlushDoesNotBlockReaders(t *testing.T) {
	stuck := newFakeCollector(t, true)
	next := newFakeCollector(t, false)
	o := newTracingComponent(t, stuck)
	old := o.TracerProvider()
	emitSpan(o)

	reloaded := runAsync(func() { o.OnConfigReload(reloadSource, tracingConfig(next, nil)) })
	stuck.awaitExport(t) // the flush of the replaced provider has started

	readAll(t, o)
	if got := o.TracerProvider(); got == old || got == nil {
		t.Fatal("new provider is not live while the old one is still flushing")
	}
	if otel.GetTracerProvider() != o.TracerProvider() {
		t.Fatal("global tracer provider is not the new one")
	}

	awaitDone(t, reloaded, 10*time.Second, "OnConfigReload")

	// New provider exports to the new collector.
	emitSpan(o)
	flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := o.TracerProvider().(*sdktrace.TracerProvider).ForceFlush(flushCtx); err != nil {
		t.Fatalf("ForceFlush on the new provider: %v", err)
	}
	if next.calls.Load() == 0 {
		t.Fatal("new provider never exported to the new collector")
	}
	if got := o.currentEndpoint(); got != next.endpoint {
		t.Fatalf("trace endpoint = %q, want %q", got, next.endpoint)
	}
}

// TestDisablingTracingFlushDoesNotBlockReaders covers the stop branch: turning
// tracing off flushes the old provider to a stuck collector.
func TestDisablingTracingFlushDoesNotBlockReaders(t *testing.T) {
	stuck := newFakeCollector(t, true)
	o := newTracingComponent(t, stuck)
	old := o.TracerProvider()
	emitSpan(o)

	reloaded := runAsync(func() {
		o.OnConfigReload(reloadSource, &ObservabilityConfig{Tracing: boolPtr(false), TraceEndpoint: stuck.endpoint, TraceInsecure: true})
	})
	stuck.awaitExport(t)

	readAll(t, o)
	awaitDone(t, reloaded, 10*time.Second, "OnConfigReload")

	if o.TracerProvider() != nil {
		t.Fatal("tracing still on after being disabled")
	}
	if otel.GetTracerProvider() == old {
		t.Fatal("global tracer provider still points at the stopped provider")
	}
}

// TestSlowProviderBuildDoesNotBlockReaders covers the build step and the swap
// guard: readers and Shutdown must not queue behind a slow build, and a build
// that finishes after Shutdown must not be installed.
func TestSlowProviderBuildDoesNotBlockReaders(t *testing.T) {
	first := newFakeCollector(t, false)
	next := newFakeCollector(t, false)
	o := newTracingComponent(t, first)

	started := make(chan struct{}, 1)
	gate := make(chan struct{})
	var openGate sync.Once
	release := func() { openGate.Do(func() { close(gate) }) }
	// Registered after the component's cleanup, so it runs first: a failed
	// guard must free the build instead of hanging the cleanup's Shutdown.
	t.Cleanup(release)
	prevBuild := buildTracerProvider
	buildTracerProvider = func(ctx context.Context, endpoint, service string, insecure bool, caFile string, ratio float64) (*sdktrace.TracerProvider, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-gate
		return prevBuild(ctx, endpoint, service, insecure, caFile, ratio)
	}
	t.Cleanup(func() { buildTracerProvider = prevBuild })

	reloaded := runAsync(func() { o.OnConfigReload(reloadSource, tracingConfig(next, nil)) })
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("reload never started building")
	}

	readAll(t, o)
	within(t, readerBudget, "Shutdown", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := o.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})

	release()
	awaitDone(t, reloaded, 10*time.Second, "OnConfigReload")

	o.mu.Lock()
	installed := o.tp != nil
	o.mu.Unlock()
	if installed {
		t.Fatal("reload installed a tracer provider after Shutdown")
	}
}

// TestFailedTracingReloadKeepsLastGood pins the failure path: a provider that
// cannot be built leaves the old provider and the old settings in place.
func TestFailedTracingReloadKeepsLastGood(t *testing.T) {
	first := newFakeCollector(t, false)
	next := newFakeCollector(t, false)
	o := newTracingComponent(t, first)
	old := o.TracerProvider()
	bad := 1.5 // outside 0–1, so the build is rejected

	o.OnConfigReload(reloadSource, tracingConfig(next, &bad))

	if o.TracerProvider() != old {
		t.Fatal("failed reload replaced the last-good tracer provider")
	}
	if got := o.currentEndpoint(); got != first.endpoint {
		t.Fatalf("trace endpoint = %q after failed reload, want last-good %q", got, first.endpoint)
	}
	o.mu.Lock()
	ratio := o.sampleRatio
	o.mu.Unlock()
	if ratio != 1 {
		t.Fatalf("sample ratio = %v after failed reload, want last-good 1", ratio)
	}
}

// TestConcurrentTracingReloadsAndReaders hammers swap against readers. Its value
// is under -race: every field the readers touch must be guarded across reloads.
func TestConcurrentTracingReloadsAndReaders(t *testing.T) {
	a := newFakeCollector(t, false)
	b := newFakeCollector(t, false)
	o := newTracingComponent(t, a)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var failures atomic.Int64
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				rec := httptest.NewRecorder()
				o.readinessHandler(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
				if rec.Code != http.StatusOK {
					failures.Add(1)
				}
				_ = o.Address()
				if o.TracerProvider() == nil {
					failures.Add(1) // a swap must never expose "no provider"
				}
				_ = collectLog(o)
			}
		}()
	}

	targets := []*fakeCollector{b, a}
	for i := 0; i < 6; i++ {
		o.OnConfigReload(reloadSource, tracingConfig(targets[i%2], nil))
	}
	close(stop)
	wg.Wait()

	if got := failures.Load(); got != 0 {
		t.Fatalf("%d reader calls failed during reloads", got)
	}
	if got := o.currentEndpoint(); got != a.endpoint {
		t.Fatalf("trace endpoint = %q after storm, want %q", got, a.endpoint)
	}
}
