package k8slib

import (
	"context"
	"fmt"
	"time"

	"github.com/graphene-ci/temporal-entity/pkg/entdefine"
	entity "github.com/graphene-ci/temporal-entity/pkg/entity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/graphene-ci/library/k8s/internal/contract"
	"github.com/graphene-ci/pipeline/pkg/flow/ownership"
)

// Every Kubernetes resource is a temporal-entity: Init = server-side
// apply + converge to ready, ReconcileEvery = drift detection and
// healing, Finalize = delete + wait gone. One entity definition per
// kind; the definition is untyped inside (manifests travel as maps),
// the user's typing lives at the Resource[T] boundary and in the hooks,
// which decode the live object before calling user knowledge.

// k8sSpec is the entity spec: the desired manifest and which cluster.
type k8sSpec = contract.Spec
type k8sState = contract.State

// kindConfig is the per-kind knowledge, wrapped untyped.
type kindConfig struct {
	ready          func(live map[string]any) (bool, error)
	failed         func(live map[string]any) error
	drifted        func(desired, live map[string]any) (bool, error)
	reconcileEvery time.Duration
	pollInterval   time.Duration
	timeout        time.Duration
}

func (c *kindConfig) defaults() {
	if c.ready == nil {
		c.ready = func(live map[string]any) (bool, error) {
			return isReady(&unstructured.Unstructured{Object: live}), nil
		}
	}
	if c.reconcileEvery == 0 {
		c.reconcileEvery = 30 * time.Second
	}
	if c.pollInterval == 0 {
		c.pollInterval = 5 * time.Second
	}
	if c.timeout == 0 {
		c.timeout = 20 * time.Minute
	}
}

// kindEntry is one registered kind of this process.
type kindEntry struct {
	key string
	cfg kindConfig
	def *entdefine.Definition[k8sSpec, k8sState]
	// live reads the kind's object as the cluster has it now; nil when
	// there is none. A seam for tests, which have no cluster.
	live func(context.Context, probeRequest) (*unstructured.Unstructured, error)
}

// probeActivityName is the kind's probe: one activity per kind, for the
// kind's knowledge judges inside it.
func (e *kindEntry) probeActivityName() string { return probeActivityNamePrefix + e.key }

// probeActivity answers what the kind's object is now. Judged, it applies
// the kind's knowledge where the object is and carries the verdict — the
// conditions, ready, failed — instead of the object: a record that
// checks its object every half minute and got the object back each time
// spent 21 KB of history per check, and spends 1.3 KB for the verdict.
// Unjudged, it says only whether the object is there and whether it
// changed: what a tick or a finalizer needs.
func (e *kindEntry) probeActivity(ctx context.Context, req probeRequest) (probeResult, error) {
	live, err := e.live(ctx, req)
	if err != nil || live == nil {
		return probeResult{}, err
	}
	res := probeResult{
		Exists:  true,
		Changed: resourceVersionOf(live.Object) != req.Seen,
	}
	if req.WithObject {
		res.Object = live.Object
	}
	if !req.Judge {
		return res, nil
	}
	res.Ready = true
	conditions := contract.ConditionsOf(live.Object)
	res.Summary = contract.Summary(conditions)
	if res.Summary != req.Reported {
		res.Conditions = conditions
	}
	if e.cfg.ready != nil {
		if res.Ready, err = e.cfg.ready(live.Object); err != nil {
			return probeResult{}, err
		}
	}
	if e.cfg.failed != nil {
		if failure := e.cfg.failed(live.Object); failure != nil {
			res.Failure, res.Ready = failure.Error(), false
			// A failure is said with what the controller said of it.
			res.Conditions = conditions
		}
	}
	return res, nil
}

// probeOf is the probe of the object a spec declares.
func (e *kindEntry) probeOf(spec k8sSpec) probeRequest {
	u := unstructured.Unstructured{Object: spec.Manifest}
	return probeRequest{
		Kubeconfig: spec.Kubeconfig, InCluster: spec.InCluster,
		APIVersion: u.GetAPIVersion(), Kind: u.GetKind(), Namespace: u.GetNamespace(), Name: u.GetName(),
	}
}

// newKind builds a definition scoped to one pipeline preparation.
func newKind(key string, cfg kindConfig) *kindEntry {
	cfg.defaults()
	e := &kindEntry{key: key, cfg: cfg, live: liveObject}
	e.def = entdefine.New[k8sSpec, k8sState](entity.KindName(key),
		entdefine.WithInit[k8sSpec, k8sState](e.initEntity),
		entdefine.WithFinalize[k8sSpec, k8sState](e.finalizeEntity),
		entdefine.WithReconcileEvery[k8sSpec, k8sState](cfg.reconcileEvery, e.reconcileEntity),
		entdefine.WithSearchAttributes[k8sSpec, k8sState](true),
	)
	// The tree half: k8s resources are owned like every system record.
	ownership.Register(e.def, func(s *k8sState) *ownership.State { return &s.State })
	return e
}

// initAttempts bounds an ops activity during convergence: a cluster that
// refuses apply or observe ten times in a row (~8 minutes of backoff) is
// a failure of the declaration, not a reason to wait forever.
const initAttempts = 10

// initCtx is activityCtx with the convergence bound.
func (e *kindEntry) initCtx(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    time.Minute,
			MaximumAttempts:    initAttempts,
		},
	})
}

func (e *kindEntry) activityCtx(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    time.Minute,
		},
	})
}

// withdrawTimeout bounds the removal of an object whose declaration
// failed: a controller finishing the delete of what it half-created.
const withdrawTimeout = 10 * time.Minute

// initEntity applies the manifest and converges until the kind's ready
// knowledge says so. A declaration that FAILS — refused, broken by the
// kind's knowledge, not ready in time — takes its object out of the
// cluster before the record closes: a failed record is gone from the
// tree, and an object left behind would be one nobody deletes, which a
// controller keeps creating until the cloud lets it (a network refused
// for quota appears an hour later, and everything that resolves it by
// name follows). An init cut by deletion is not withdrawn here: the
// finalizer runs then.
func (e *kindEntry) initEntity(ctx workflow.Context, spec k8sSpec) (k8sState, error) {
	st, err := e.converge(ctx, spec)
	if err == nil || ctx.Err() != nil {
		return st, err
	}
	if werr := e.withdraw(ctx, st); werr != nil {
		workflow.GetLogger(ctx).Error("failed declaration left its object in the cluster",
			"object", st.Live["metadata"], "error", werr)
		_ = workflow.ExecuteActivity(e.initCtx(ctx), conditionsActivityName, conditionsNote{
			Conditions: st.Conditions, Note: "the failed declaration's object is still in the cluster: " + werr.Error(),
		}).Get(ctx, nil)
	}
	return st, err
}

// withdraw takes the object of a failed declaration out of the cluster
// before the record closes, and waits for it to be gone for a bounded
// time: the controller must not finish creating it an hour later, when
// the quota frees up, for a record that no longer exists. Whatever is
// still there is said aloud by the caller.
func (e *kindEntry) withdraw(ctx workflow.Context, st k8sState) error {
	if st.Live == nil {
		return nil
	}
	actx := e.initCtx(ctx)
	if err := workflow.ExecuteActivity(actx, deleteActivityName, opRequest{
		Kubeconfig: st.Kubeconfig, InCluster: st.InCluster, Manifest: st.Live}).Get(ctx, nil); err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	return e.awaitGone(ctx, actx, st, withdrawTimeout, e.cfg.pollInterval)
}

// awaitGone waits until the object is not in the cluster any more. A
// bound above zero turns an object that outstays it into an error saying
// how long it stayed; without one the wait is as long as the record's.
func (e *kindEntry) awaitGone(ctx, actx workflow.Context, st k8sState, bound, every time.Duration) error {
	u := unstructured.Unstructured{Object: st.Live}
	probe := probeRequest{
		Kubeconfig: st.Kubeconfig, InCluster: st.InCluster,
		APIVersion: u.GetAPIVersion(), Kind: u.GetKind(), Namespace: u.GetNamespace(), Name: u.GetName(),
	}
	deadline := workflow.Now(ctx).Add(bound)
	for {
		var res probeResult
		if err := workflow.ExecuteActivity(actx, e.probeActivityName(), probe).Get(ctx, &res); err != nil {
			return fmt.Errorf("observe: %w", err)
		}
		if !res.Exists {
			return nil
		}
		if bound > 0 && !workflow.Now(ctx).Before(deadline) {
			return fmt.Errorf("still present after %s", bound)
		}
		if err := workflow.Sleep(ctx, every); err != nil {
			return err
		}
	}
}

// converge is the declaration proper: apply, then probe until ready. The
// probes carry the judgement, so a slow convergence costs little; the
// object itself is fetched once, when the record keeps it.
func (e *kindEntry) converge(ctx workflow.Context, spec k8sSpec) (k8sState, error) {
	var st k8sState
	owner := spec.Owner
	if owner != "" {
		ownership.Init(ctx, &st.State, owner)
	}
	// The DESIRED manifest is the teardown fallback from the first
	// moment: an init aborted by deletion (or failed after apply) must
	// still leave the finalizer something to delete. Observed replaces
	// it on readiness; delete tolerates not-found.
	st.Kubeconfig = spec.Kubeconfig
	st.InCluster = spec.InCluster
	st.Live = spec.Manifest
	actx := e.initCtx(ctx)
	req := opRequest{Kubeconfig: spec.Kubeconfig, InCluster: spec.InCluster, Manifest: spec.Manifest}
	if err := workflow.ExecuteActivity(actx, applyActivityName, req).Get(ctx, nil); err != nil {
		return st, fmt.Errorf("apply: %w", err)
	}
	deadline := workflow.Now(ctx).Add(e.cfg.timeout)
	probe := e.probeOf(spec)
	probe.Judge = true
	for {
		var res probeResult
		if err := workflow.ExecuteActivity(actx, e.probeActivityName(), probe).Get(ctx, &res); err != nil {
			return st, fmt.Errorf("observe: %s", contract.Explain(err.Error(), nil))
		}
		if res.Exists {
			// What the controller says while the object converges is the
			// record's news NOW — "the cloud refuses: quota exceeded" —
			// not a line in the timeout twenty minutes later.
			if res.Summary != probe.Reported {
				probe.Reported = res.Summary
				// And whoever waits for the record hears the refusal it is
				// waiting out, until the controller stops saying it.
				entdefine.Say(ctx, contract.Summary(contract.Refusals(res.Conditions)))
				_ = workflow.ExecuteActivity(actx, conditionsActivityName, conditionsNote{Conditions: res.Conditions}).Get(ctx, nil)
			}
			if res.Failure != "" {
				return st, temporal.NewNonRetryableApplicationError(
					contract.Explain("failed: "+res.Failure, res.Conditions), "k8s.failed", nil)
			}
			if res.Ready {
				// Kept as it is the moment the record is ready to serve.
				probe.WithObject = true
				var kept probeResult
				if err := workflow.ExecuteActivity(actx, e.probeActivityName(), probe).Get(ctx, &kept); err != nil {
					return st, fmt.Errorf("keep the object: %s", contract.Explain(err.Error(), nil))
				}
				if kept.Exists && kept.Object != nil {
					if !kept.Ready && kept.Failure != "" {
						return st, temporal.NewNonRetryableApplicationError(
							contract.Explain("failed: "+kept.Failure, kept.Conditions), "k8s.failed", nil)
					}
					if kept.Ready {
						st.Live = kept.Object
						return st, nil
					}
				}
			}
		}
		if !workflow.Now(ctx).Before(deadline) {
			return st, temporal.NewNonRetryableApplicationError(
				contract.Explain(fmt.Sprintf("did not become ready within %s", e.cfg.timeout), res.Conditions), "k8s.timeout", nil)
		}
		if err := workflow.Sleep(ctx, e.cfg.pollInterval); err != nil {
			return st, err
		}
	}
}

// reconcileEntity is the drift tick: gone or drifted — re-apply and
// count the heal. The tick probes: it learns whether the object is there
// and whether it changed since the record kept it, and reads the object
// itself only then. An object that did not change cannot have drifted
// from what it was judged to be.
func (e *kindEntry) reconcileEntity(ctx workflow.Context, ec *entdefine.Ctx[k8sSpec, k8sState]) error {
	if ec.Phase() != entity.PhaseReady {
		return nil
	}
	actx := e.activityCtx(ctx)
	spec := ec.Spec()
	st := ec.State()
	probe := e.probeOf(spec)
	probe.Seen = resourceVersionOf(st.Live)
	var res probeResult
	if err := workflow.ExecuteActivity(actx, e.probeActivityName(), probe).Get(ctx, &res); err != nil {
		return err
	}
	drifted := !res.Exists
	if res.Exists && res.Changed {
		// Changed since it was kept: read it once and let the kind's
		// knowledge judge.
		var obs observation
		if err := workflow.ExecuteActivity(actx, observeActivityName, identityRequest(probe)).Get(ctx, &obs); err != nil {
			return fmt.Errorf("read the changed object: %w", err)
		}
		if obs.Exists {
			st.Live = obs.Manifest
			if e.cfg.drifted != nil {
				var err error
				if drifted, err = e.cfg.drifted(spec.Manifest, obs.Manifest); err != nil {
					return fmt.Errorf("drift check: %w", err)
				}
			}
		} else {
			drifted = true
		}
	}
	st.Drifted = drifted
	if drifted {
		req := opRequest{Kubeconfig: spec.Kubeconfig, InCluster: spec.InCluster, Manifest: spec.Manifest}
		if err := workflow.ExecuteActivity(actx, applyActivityName, req).Get(ctx, nil); err != nil {
			return fmt.Errorf("heal: %w", err)
		}
		st.Heals++
		st.Drifted = false
	}
	return nil
}

// finalizeEntity deletes the object and waits for it to be gone.
func (e *kindEntry) finalizeEntity(ctx workflow.Context, st *k8sState) error {
	if st.Live == nil {
		return nil
	}
	actx := e.activityCtx(ctx)
	if err := workflow.ExecuteActivity(actx, deleteActivityName, opRequest{
		Kubeconfig: st.Kubeconfig, InCluster: st.InCluster, Manifest: st.Live}).Get(ctx, nil); err != nil {
		return err
	}
	return e.awaitGone(ctx, actx, *st, 0, 2*time.Second)
}
