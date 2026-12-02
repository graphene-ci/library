package dockerlib

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/docker/docker/api/types/container"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/graphene-ci/pipeline/pkg/machine"
)

// The standard OTLP exporter variables every OpenTelemetry SDK reads, and
// the W3C trace context variables.
const (
	envOTLPEndpoint = "OTEL_EXPORTER_OTLP_ENDPOINT"
	envOTLPInsecure = "OTEL_EXPORTER_OTLP_INSECURE"
	envTraceparent  = "TRACEPARENT"
)

// tracePropagator is the W3C pair the whole system speaks: trace context
// and baggage. Explicit, not the global propagator: the context must not
// depend on whether an SDK was set up in this process first.
var tracePropagator = propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})

// withTelemetry wires a container's telemetry to the run: its OTLP
// exporter points at the executor's local intake, so a tool that speaks
// OpenTelemetry reports into the run without being told anything (no door
// address, no token), and its environment carries the W3C context of the
// activity starting it — TRACEPARENT, TRACESTATE, BAGGAGE — so the tool's
// own spans continue the activity (a Job: the activity lives as long as
// the job) or link to it (a Container record: the activity ends when the
// container starts; the tool starts its own roots linked to that start).
// The context is added wherever a span is open, with or without an intake.
// Nothing is added when the user set the endpoint or the trace parent
// themselves (their collector and their trace are their business) or when
// no intake runs and no span is open. The spec's own Config is left
// untouched.
func withTelemetry(ctx context.Context, cfg *container.Config, host *container.HostConfig) *container.Config {
	if cfg == nil {
		return nil
	}
	var added []string
	if !hasEnv(cfg.Env, envOTLPEndpoint) {
		// A container on the host network reaches the intake on the
		// loopback, any other through the docker bridge.
		onHost := host != nil && host.NetworkMode.IsHost()
		if ep := machine.OTLPEndpoint(!onHost); ep != "" {
			added = append(added, envOTLPEndpoint+"=http://"+ep, envOTLPInsecure+"=true")
		}
	}
	if !hasEnv(cfg.Env, envTraceparent) {
		added = append(added, traceContext(ctx)...)
	}
	if len(added) == 0 {
		return cfg
	}
	out := *cfg
	out.Env = append(slices.Clone(cfg.Env), added...)
	return &out
}

// traceContext renders the span on ctx as W3C environment variables, in a
// fixed order; nothing without a span.
func traceContext(ctx context.Context) []string {
	if !trace.SpanFromContext(ctx).SpanContext().IsValid() {
		return nil
	}
	carrier := propagation.MapCarrier{}
	tracePropagator.Inject(ctx, carrier)
	var out []string
	for _, key := range slices.Sorted(maps.Keys(carrier)) {
		if value := carrier.Get(key); value != "" {
			out = append(out, strings.ToUpper(key)+"="+value)
		}
	}
	return out
}

func hasEnv(env []string, key string) bool {
	for _, kv := range env {
		if k, _, _ := strings.Cut(kv, "="); k == key {
			return true
		}
	}
	return false
}
