package k8slib

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/graphene-ci/temporal-entity/pkg/entclient"
	"github.com/graphene-ci/temporal-entity/pkg/entdefine"
	entity "github.com/graphene-ci/temporal-entity/pkg/entity"
)

// cloudObject is a managed resource the size a cloud provider's are:
// a spec of parameters and a status of what the provider observed.
func cloudObject(revision int) map[string]any {
	fields := map[string]any{
		"apiVersion": "compute.yandex-cloud.jet.crossplane.io/v1alpha1", "kind": "Instance",
		"metadata": map[string]any{"name": "stroppy-stroppy-io-run-1-db-1", "resourceVersion": fmt.Sprintf("%d", revision),
			"annotations": map[string]any{"crossplane.io/external-name": "fv45ag4mo6qc50nm15eh", "deletionPolicy": "Delete"}},
	}
	spec := map[string]any{}
	for i := range 90 {
		spec[fmt.Sprintf("forProvider.field%02d", i)] = fmt.Sprintf("value-%d", i)
	}
	spec["forProvider.resources"] = map[string]any{"cores": "32", "memory": "137438953472"}
	fields["spec"] = spec
	status := map[string]any{"phase": "Running"}
	observed := map[string]any{}
	for i := range 160 {
		observed[fmt.Sprintf("atProvider.field%03d", i)] = fmt.Sprintf("observed-%d", i)
	}
	var conditions []any
	for i := range 6 {
		conditions = append(conditions, map[string]any{"type": fmt.Sprintf("Ready%02d", i), "status": "True", "reason": "Available",
			"message": "Resource is current", "lastTransitionTime": "2026-12-10T22:36:14Z"})
	}
	observed["status.conditions"] = conditions
	status["atProvider"] = observed
	fields["status"] = status
	return fields
}

// Against a real dev server, opt-in (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI):
// the measurement a k8s record's reconcile tick is decided by — what one
// tick of checking an object that did not change costs in history.
// tickHistoryBound is the history one reconcile tick of an unchanged
// object may cost.
const tickHistoryBound int64 = 2048

func TestReconcileTickHistory(t *testing.T) {
	if ok, err := strconv.ParseBool(os.Getenv("GRAPHENE_TEMPORAL_IT")); err != nil || !ok {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	const ticks = 20
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath: os.Getenv("TEMPORAL_CLI"), ClientOptions: &client.Options{}, LogLevel: "error",
		SearchAttributes: temporal.NewSearchAttributes(
			entdefine.SearchAttrKind.ValueSet("seed"),
			entdefine.SearchAttrPhase.ValueSet("seed"),
			entdefine.SearchAttrLabels.ValueSet([]string{"seed=seed"}),
		),
	})
	require.NoError(t, err)
	defer func() { _ = srv.Stop() }()
	cl := srv.Client()

	const queue = "k8s-history"
	e := newKind("k8s.compute.yandex-cloud.jet.crossplane.io.v1alpha1.Instance", kindConfig{
		reconcileEvery: 2 * time.Second, pollInterval: 2 * time.Second, timeout: time.Minute,
	})
	w := worker.New(cl, queue, worker.Options{})
	require.NoError(t, e.def.Register(w))
	w.RegisterActivityWithOptions(func(context.Context, opRequest) error { return nil },
		activity.RegisterOptions{Name: applyActivityName})
	// The cluster's object: one revision for the whole run, as a machine
	// that is up and running is.
	live := &unstructured.Unstructured{Object: cloudObject(1)}
	e.live = func(context.Context, probeRequest) (*unstructured.Unstructured, error) { return live, nil }
	w.RegisterActivityWithOptions(e.probeActivity, activity.RegisterOptions{Name: e.probeActivityName()})
	w.RegisterActivityWithOptions(func(context.Context, opRequest) (observation, error) {
		return observation{Exists: true, Manifest: live.Object}, nil
	}, activity.RegisterOptions{Name: observeActivityName})
	w.RegisterActivityWithOptions(func(context.Context, opRequest) error { return nil },
		activity.RegisterOptions{Name: deleteActivityName})
	w.RegisterActivityWithOptions(func(context.Context, conditionsNote) error { return nil },
		activity.RegisterOptions{Name: conditionsActivityName})
	require.NoError(t, w.Start())
	defer w.Stop()

	entities := entclient.Bind(e.def, cl, queue)
	_, err = entities.CreateOrAttach(ctx, "stroppy-stroppy-io-run-1-db-1", k8sSpec{InCluster: true, Manifest: cloudObject(0)})
	require.NoError(t, err)
	ready := false
	for !ready {
		d, err := entities.Describe(ctx, "stroppy-stroppy-io-run-1-db-1")
		require.NoError(t, err)
		ready = d.Phase == entity.PhaseReady
		time.Sleep(200 * time.Millisecond)
	}
	before := history(t, ctx, cl, entities)
	time.Sleep(ticks * e.cfg.reconcileEvery)
	after := history(t, ctx, cl, entities)
	t.Logf("MEASURE %d reconcile ticks of an unchanged object: +%d events, +%d bytes; %d bytes and %.1f events per tick",
		ticks, after.length-before.length, after.size-before.size, (after.size-before.size)/ticks, float64(after.length-before.length)/ticks)
	// The bound the probe was made for: a check that carries the object
	// costs the object's size (21 KB for this one), a check that carries
	// the judgement a few hundred bytes.
	require.LessOrEqual(t, (after.size-before.size)/ticks, tickHistoryBound,
		"one reconcile tick of an unchanged object must not carry the object")

	require.NoError(t, entities.Delete(ctx, "stroppy-stroppy-io-run-1-db-1"))
}

type historySize struct {
	length, size int64
}

func history(t *testing.T, ctx context.Context, cl client.Client, me *entclient.Client[k8sSpec, k8sState]) historySize {
	t.Helper()
	d, err := cl.DescribeWorkflowExecution(ctx, me.WorkflowID("stroppy-stroppy-io-run-1-db-1"), "")
	require.NoError(t, err)
	return historySize{d.GetWorkflowExecutionInfo().GetHistoryLength(), d.GetWorkflowExecutionInfo().GetHistorySizeBytes()}
}
