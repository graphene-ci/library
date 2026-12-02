package dockerlib

import (
	"context"
	"regexp"
	"testing"

	"github.com/docker/docker/api/types/container"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// traced returns ctx carrying a sampled remote span with trace state and
// baggage, and the traceparent that context renders to.
func traced(t *testing.T, ctx context.Context) (context.Context, string) {
	t.Helper()
	ts, err := trace.ParseTraceState("vendor=abc")
	require.NoError(t, err)
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3},
		SpanID:     trace.SpanID{4, 5},
		TraceFlags: trace.FlagsSampled,
		TraceState: ts,
	})
	bag, err := baggage.Parse("tenant=acme")
	require.NoError(t, err)
	ctx = baggage.ContextWithBaggage(trace.ContextWithRemoteSpanContext(ctx, sc), bag)
	carrier := propagation.HeaderCarrier{}
	tracePropagator.Inject(ctx, carrier)
	return ctx, carrier.Get("traceparent")
}

// A container learns the intake from the executor's environment and the
// trace context from the activity starting it; a user's own endpoint or
// trace parent is respected; without an intake and without a span nothing
// is added.
func TestWithTelemetry(t *testing.T) {
	t.Setenv("GRAPHENE_OTLP_ENDPOINT", "127.0.0.1:41000")
	t.Setenv("GRAPHENE_OTLP_ENDPOINT_BRIDGE", "172.17.0.1:41000")

	plain := context.Background()
	base := &container.Config{Image: "x", Env: []string{"A=1"}}
	got := withTelemetry(plain, base, nil)
	require.Equal(t, []string{"A=1", "OTEL_EXPORTER_OTLP_ENDPOINT=http://172.17.0.1:41000", "OTEL_EXPORTER_OTLP_INSECURE=true"}, got.Env)
	require.Equal(t, []string{"A=1"}, base.Env, "the spec is not mutated")

	got = withTelemetry(plain, base, &container.HostConfig{NetworkMode: "host"})
	require.Equal(t, "OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:41000", got.Env[1])

	own := &container.Config{Env: []string{"OTEL_EXPORTER_OTLP_ENDPOINT=http://mine:4317"}}
	require.Same(t, own, withTelemetry(plain, own, nil))

	t.Setenv("GRAPHENE_OTLP_ENDPOINT_BRIDGE", "")
	require.Same(t, base, withTelemetry(plain, base, nil), "no bridge address, nothing a bridged container could reach")
	t.Setenv("GRAPHENE_OTLP_ENDPOINT", "")
	require.Same(t, base, withTelemetry(plain, base, &container.HostConfig{NetworkMode: "host"}))
	require.Nil(t, withTelemetry(plain, nil, nil))
}

// The trace context of the starting activity reaches the container as
// TRACEPARENT, TRACESTATE and BAGGAGE, with or without an intake, unless
// the spec names its own trace parent.
func TestWithTelemetryTraceContext(t *testing.T) {
	traceparent := regexp.MustCompile(`^TRACEPARENT=00-01020300000000000000000000000000-0405000000000000-01$`)
	// The trace context comes last, its variables sorted by name.
	want := []string{"BAGGAGE=tenant=acme", "TRACEPARENT=", "TRACESTATE=vendor=abc"}

	for _, c := range []struct {
		name     string
		endpoint string
		spec     []string
	}{
		{name: "beside the intake", endpoint: "127.0.0.1:41000"},
		{name: "without an intake"},
		{name: "beside the user's own endpoint", endpoint: "http://mine:4317", spec: []string{"OTEL_EXPORTER_OTLP_ENDPOINT=http://mine:4317"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("GRAPHENE_OTLP_ENDPOINT", "")
			if c.endpoint != "" && len(c.spec) == 0 {
				t.Setenv("GRAPHENE_OTLP_ENDPOINT", c.endpoint)
			}
			ctx, rendered := traced(t, context.Background())
			spec := append([]string{"A=1"}, c.spec...)
			env := withTelemetry(ctx, &container.Config{Env: spec}, &container.HostConfig{NetworkMode: "host"}).Env
			// Everything the intake added comes first, the trace context last.
			require.Subset(t, env, spec)
			traceEnv := env[len(env)-len(want):]
			for i, prefix := range want {
				require.True(t, hasPrefix(traceEnv[i], prefix), "env %v lacks %q", env, prefix)
			}
			require.Equal(t, "TRACEPARENT="+rendered, traceEnv[1])
			require.True(t, traceparent.MatchString(traceEnv[1]), traceEnv[1])
		})
	}

	own := &container.Config{Env: []string{"TRACEPARENT=00-ffffffffffffffffffffffffffffffff-ffffffffffffffff-01"}}
	require.Same(t, own, withTelemetry(mustTraced(t), own, nil), "the spec's own trace parent wins")
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

func mustTraced(t *testing.T) context.Context {
	t.Helper()
	ctx, _ := traced(t, context.Background())
	return ctx
}
