package k8slib

import (
	"context"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/graphene-ci/temporal-entity/pkg/entdefine"
)

// Against a real dev server, opt-in (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI):
// a run that waits for a machine the cloud keeps refusing says which one
// and why, in the pending step `run status` reads; when the refusal passes
// the run goes on.
func TestARunSaysWhatItsMachineWaitsFor(t *testing.T) {
	if ok, err := strconv.ParseBool(os.Getenv("GRAPHENE_TEMPORAL_IT")); err != nil || !ok {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath: os.Getenv("TEMPORAL_CLI"), ClientOptions: &client.Options{}, LogLevel: "error",
		SearchAttributes: temporal.NewSearchAttributes(entdefine.SearchAttrKind.ValueSet("seed"), entdefine.SearchAttrPhase.ValueSet("seed"),
			entdefine.SearchAttrLabels.ValueSet([]string{"seed=seed"})),
	})
	require.NoError(t, err)
	defer func() { _ = srv.Stop() }()
	cl := srv.Client()

	const kind, queue = "k8s..v1.Instance", "k8s-waiting"
	e := newKind(kind, kindConfig{reconcileEvery: time.Hour, pollInterval: 200 * time.Millisecond, timeout: time.Minute,
		ready: func(live map[string]any) (bool, error) { return live["ready"] == true, nil }})
	manifest := map[string]any{"apiVersion": "v1", "kind": "Instance", "metadata": map[string]any{"name": "compute-3"}}
	var capacity atomic.Bool
	e.live = func(context.Context, probeRequest) (*unstructured.Unstructured, error) {
		object := map[string]any{"apiVersion": "v1", "kind": "Instance", "metadata": map[string]any{"name": "compute-3"}, "ready": capacity.Load()}
		if !capacity.Load() {
			object["status"] = map[string]any{"conditions": []any{
				map[string]any{"type": "Ready", "status": "False", "reason": "Creating"},
				map[string]any{"type": "LastAsyncOperation", "status": "False", "reason": "ApplyFailure", "message": "not enough resources in zone"},
			}}
		}
		return &unstructured.Unstructured{Object: object}, nil
	}
	w := worker.New(cl, queue, worker.Options{})
	require.NoError(t, e.def.Register(w))
	w.RegisterActivityWithOptions(e.probeActivity, activity.RegisterOptions{Name: e.probeActivityName()})
	w.RegisterActivityWithOptions(func(context.Context, opRequest) error { return nil }, activity.RegisterOptions{Name: applyActivityName})
	w.RegisterActivityWithOptions(func(context.Context, conditionsNote) error { return nil }, activity.RegisterOptions{Name: conditionsActivityName})
	w.RegisterActivityWithOptions(makeDeclare(cl, map[string]*kindEntry{kind: e}), activity.RegisterOptions{Name: declareActivityName})
	run := func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute, HeartbeatTimeout: 3 * time.Second})
		return workflow.ExecuteActivity(ctx, declareActivityName, declareRequest{Kind: kind, Name: "compute-3", TaskQueue: queue,
			Spec: k8sSpec{InCluster: true, Manifest: manifest}}).Get(ctx, nil)
	}
	w.RegisterWorkflowWithOptions(run, workflow.RegisterOptions{Name: "pipeline"})
	require.NoError(t, w.Start())
	defer w.Stop()

	started, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/r", TaskQueue: queue}, "pipeline")
	require.NoError(t, err)
	want := kind + "/compute-3: creating, LastAsyncOperation=False (ApplyFailure: not enough resources in zone)"
	var said string
	require.Eventually(t, func() bool {
		desc, err := cl.DescribeWorkflowExecution(ctx, "run/r", "")
		if err != nil || len(desc.GetPendingActivities()) != 1 {
			return false
		}
		details := desc.GetPendingActivities()[0].GetHeartbeatDetails()
		return details != nil && converter.GetDefaultDataConverter().FromPayloads(details, &said) == nil && strings.Contains(said, "not enough")
	}, 20*time.Second, 100*time.Millisecond, "the run never said it")
	require.Equal(t, want, said)
	capacity.Store(true)
	require.NoError(t, started.Get(ctx, nil))
}
