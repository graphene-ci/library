package k8slib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/graphene-ci/library/k8s/internal/contract"

	"github.com/graphene-ci/temporal-entity/pkg/entclient"
	entity "github.com/graphene-ci/temporal-entity/pkg/entity"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/graphene-ci/pipeline/pkg/pipeline"
	"github.com/graphene-ci/pipeline/pkg/ref"
	"github.com/graphene-ci/pipeline/pkg/wire"
)

// Option tunes one KIND of resources, typed by the user's own Go type —
// symmetric to a temporal-entity kind definition: readiness, drift, and
// validation are the user's knowledge, the chassis is the library's.
// The first declaration of a kind fixes its config.
type Option[T any] func(*conf[T])

type conf[T any] struct {
	ready          func(live *T) bool
	failed         func(live *T) error
	drifted        func(desired, live *T) bool
	validate       func(desired *T) error
	reconcileEvery time.Duration
	pollInterval   time.Duration
	timeout        time.Duration
	tree           []pipeline.ResourceOption
}

// WithReady replaces the default readiness (the Ready-condition /
// kstatus convention) with the user's own: a pure function of the live
// object.
func WithReady[T any](fn func(live *T) bool) Option[T] {
	return func(c *conf[T]) { c.ready = fn }
}

// WithFailed says when the object is broken for good: called on every
// observation while the object converges, a non-nil error ends the
// declaration at once — no waiting out the timeout, no retry — with the
// error and the last observed conditions as its reason. A cloud that
// refuses for quota or permission will not change its mind in twenty
// minutes:
//
//	k8slib.WithFailed(func(live *Instance) error {
//		for _, c := range live.Status.Conditions {
//			if c.Type == "Synced" && c.Status == "False" && strings.Contains(c.Message, "Quota") {
//				return errors.New(c.Message)
//			}
//		}
//		return nil
//	})
func WithFailed[T any](fn func(live *T) error) Option[T] {
	return func(c *conf[T]) { c.failed = fn }
}

// WithDrifted adds drift knowledge: the reconcile tick re-applies when
// it reports true. Without it only disappearance counts as drift.
func WithDrifted[T any](fn func(desired, live *T) bool) Option[T] {
	return func(c *conf[T]) { c.drifted = fn }
}

// WithValidate rejects a bad desired object before anything runs.
func WithValidate[T any](fn func(desired *T) error) Option[T] {
	return func(c *conf[T]) { c.validate = fn }
}

// WithReconcileEvery sets the drift-tick period (default 30s).
func WithReconcileEvery[T any](d time.Duration) Option[T] {
	return func(c *conf[T]) { c.reconcileEvery = d }
}

// WithPollInterval sets the convergence polling period (default 5s).
func WithPollInterval[T any](d time.Duration) Option[T] {
	return func(c *conf[T]) { c.pollInterval = d }
}

// WithTimeout bounds waiting for readiness (default 20m).
func WithTimeout[T any](d time.Duration) Option[T] {
	return func(c *conf[T]) { c.timeout = d }
}

// WithResourceOption carries the pipeline resource options of the
// declaration (pipeline.Parent, pipeline.Children) into the typed call.
func WithResourceOption[T any](opts ...pipeline.ResourceOption) Option[T] {
	return func(c *conf[T]) { c.tree = append(c.tree, opts...) }
}

// Resource declares one Kubernetes object as a graphene Resource backed
// by a temporal-entity: Init = apply + converge, ReconcileEvery = drift
// heal, Finalize = delete. name is the resource's ONE name — the entity
// id and the object's metadata.name (the library stamps it; hand-set
// ObjectMeta is not needed and a conflicting name is an error). obj is
// the user's own typed object (a k8s.io/api type, a provider's CRD
// type); Ready(ctx) returns the LIVE typed object — real ids live in
// its Status, put there by the provider, not invented here. For
// cross-resource wiring prefer the provider's native *Ref fields: the
// cluster resolves them itself.
func Resource[T any](ctx pipeline.Context, c *Client, name string, obj *T, opts ...Option[T]) pipeline.Resource[*T] {
	cfg := conf[T]{}
	for _, opt := range opts {
		opt(&cfg)
	}
	manifest, kindKey, name, err := c.manifestOf(name, obj)
	self := ref.OwnerRef(kindKey + "/" + name)

	if ctx.Recording() {
		if err == nil {
			// A k8s kind's spec is the manifest itself (typed by the
			// user's own Go type); the dictionary entry still says
			// which dimensions the kind serves.
			ctx.RecordKindInfo(kindKey, "a kubernetes object, reconciled by its record",
				nil, []string{"state", "events", "logs", "metrics", "traces"})
			ensureKindRecorded(ctx, kindKey, cfg)
		}
		ctx.RecordDeclare(self, pipeline.BuildResourceOptions(ctx, cfg.tree))
		return pipeline.NewResource[*T](ctx, self, nil)
	}

	fut, set := workflow.NewFuture(ctx)
	res := pipeline.NewResource[*T](ctx, self, fut)
	if err != nil {
		set.SetError(fmt.Errorf("k8s resource: %w", err))
		return res
	}
	if cfg.validate != nil {
		if err := cfg.validate(obj); err != nil {
			set.SetError(fmt.Errorf("validate %s: %w", self, err))
			return res
		}
	}
	o := pipeline.BuildResourceOptions(ctx, cfg.tree)
	// Declared children are CLAIMED, not implied: the transfer sets
	// their owner to this resource so the cascade sees the edge —
	// without it an agent declared as the vm's child outlived the vm.
	pipeline.AdoptChildren(ctx, self, o.Children)
	req := declareRequest{
		Kind:      kindKey,
		Name:      name,
		TaskQueue: wire.RunQueue(ctx.RunId()),
		Labels:    o.Labels,
		RunId:     string(ctx.RunId()),
		Spec:      k8sSpec{Manifest: manifest, Kubeconfig: c.kubeconfig, InCluster: c.inCluster, Owner: o.Parent},
	}
	workflow.Go(ctx, func(gctx workflow.Context) {
		actx := workflow.WithActivityOptions(gctx, workflow.ActivityOptions{
			TaskQueue:           req.TaskQueue,
			StartToCloseTimeout: cfg.timeoutOrDefault(),
			HeartbeatTimeout:    time.Minute,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    time.Second,
				BackoffCoefficient: 2,
				MaximumInterval:    time.Minute,
			},
		})
		var st k8sState
		if err := workflow.ExecuteActivity(actx, declareActivityName, req).Get(gctx, &st); err != nil {
			set.SetError(fmt.Errorf("%s: %w", self, err))
			return
		}
		live, err := decodeInto[T](st.Live)
		if err != nil {
			set.SetError(fmt.Errorf("decode live %s: %w", self, err))
			return
		}
		set.Set(live, nil)
	})
	return res
}

func (c conf[T]) timeoutOrDefault() time.Duration {
	if c.timeout > 0 {
		return c.timeout + 5*time.Minute
	}
	return 25 * time.Minute
}

// ensureKindRecorded builds the kind's entity definition from the typed
// config and records everything the workers need: the ops activities,
// the definition registration, and (once) the declare activity.
func ensureKindRecorded[T any](ctx pipeline.Context, kindKey string, cfg conf[T]) {
	if !ctx.RecordOnce("k8s.kind/" + kindKey) {
		return
	}
	registry := ctx.RecordValue("k8s.registry", func() any { return map[string]*kindEntry{} }).(map[string]*kindEntry)

	untyped := kindConfig{
		reconcileEvery: cfg.reconcileEvery,
		pollInterval:   cfg.pollInterval,
		timeout:        cfg.timeout,
	}
	if cfg.ready != nil {
		ready := cfg.ready
		untyped.ready = func(live map[string]any) (bool, error) {
			t, err := decodeInto[T](live)
			if err != nil {
				return false, err
			}
			return ready(t), nil
		}
	}
	if cfg.failed != nil {
		failed := cfg.failed
		untyped.failed = func(live map[string]any) error {
			t, err := decodeInto[T](live)
			if err != nil {
				return err
			}
			return failed(t)
		}
	}
	if cfg.drifted != nil {
		drifted := cfg.drifted
		untyped.drifted = func(desired, live map[string]any) (bool, error) {
			d, err := decodeInto[T](desired)
			if err != nil {
				return false, err
			}
			l, err := decodeInto[T](live)
			if err != nil {
				return false, err
			}
			return drifted(d, l), nil
		}
	}
	e := newKind(kindKey, untyped)
	registry[kindKey] = e
	knowledge := ctx.RecordValue(contract.RegistrationKey, func() any { return map[string]contract.Knowledge{} }).(map[string]contract.Knowledge)
	knowledge[kindKey] = contract.Knowledge{Ready: e.cfg.ready, Failed: e.cfg.failed, Timeout: e.cfg.timeout, PollInterval: e.cfg.pollInterval}

	ctx.RecordActivity(applyActivityName, applyActivity)
	ctx.RecordActivity(observeActivityName, observeActivity)
	ctx.RecordActivity(e.probeActivityName(), e.probeActivity)
	ctx.RecordActivity(deleteActivityName, deleteActivity)
	ctx.RecordActivity(conditionsActivityName, conditionsActivity)
	ctx.RecordWorker(func(w worker.Worker, _ client.Client) error {
		return e.def.Register(w)
	})
	recordDeclareOnce(ctx, registry)
}

// declareActivityName is the builtin that starts (or attaches to) the
// entity and waits for readiness — the run-worker mirror of the server's
// declare activities for system resources.
const declareActivityName = contract.DeclareActivity

// declareRequest asks the declare activity for one entity.
type declareRequest = contract.DeclareRequest

func recordDeclareOnce(ctx pipeline.Context, registry map[string]*kindEntry) {
	if !ctx.RecordOnce("k8s.declare") {
		return
	}
	ctx.RecordWorker(func(w worker.Worker, cl client.Client) error {
		w.RegisterActivityWithOptions(makeDeclare(cl, registry), activity.RegisterOptions{Name: declareActivityName})
		return nil
	})
}

// makeDeclare builds the declare activity over the worker's own client.
func makeDeclare(cl client.Client, registry map[string]*kindEntry) func(context.Context, declareRequest) (k8sState, error) {
	return func(ctx context.Context, req declareRequest) (k8sState, error) {
		e, ok := registry[req.Kind]
		if !ok {
			return k8sState{}, fmt.Errorf("kind %q was not declared during the recording pass", req.Kind)
		}
		if err := wire.ValidateUserLabels(req.Labels); err != nil {
			return k8sState{}, err
		}
		labels := make(map[string]string, len(req.Labels)+1)
		for k, v := range req.Labels {
			labels[k] = v
		}
		if req.RunId != "" {
			labels[wire.LabelRun] = req.RunId
		}
		entities := entclient.Bind(e.def, cl, req.TaskQueue)
		rid := entity.ResourceID(req.Name)
		if _, err := entities.CreateOrAttach(ctx, rid, req.Spec, entclient.WithLabels(labels)); err != nil {
			return k8sState{}, err
		}
		// An existing object keeps its spec: a different one is refused,
		// not silently ignored.
		if desc, err := entities.Describe(ctx, rid); err == nil {
			if err := pipeline.CheckRedeclare(req.Kind, req.Name, desc.Spec, req.Spec); err != nil {
				return k8sState{}, err
			}
		}
		for {
			out, err := entities.Describe(ctx, rid)
			if err != nil {
				return k8sState{}, err
			}
			switch out.Phase {
			case entity.PhaseReady:
				return out.State, nil
			case entity.PhaseCreateFailed:
				// Final: the entity has closed with its reason — the
				// conditions the cloud reported. Declaring again would
				// create the object anew and wait the same timeout out
				// for the same refusal, forever.
				reason := "failed to converge"
				if werr := cl.GetWorkflow(ctx, req.Kind+"/"+req.Name, "").Get(ctx, nil); werr != nil {
					reason = rootMessage(werr)
				}
				return k8sState{}, temporal.NewNonRetryableApplicationError(
					fmt.Sprintf("%s/%s: %s", req.Kind, req.Name, reason), "k8s.create-failed", nil)
			case entity.PhaseDeleting, entity.PhaseDeleted, entity.PhaseDeleteFailed:
				return k8sState{}, fmt.Errorf("%s/%s is going away (phase %s)", req.Kind, req.Name, out.Phase)
			case entity.PhaseCreating:
				// keep polling
			}
			activity.RecordHeartbeat(ctx, out.Progress(req.Kind+"/"+req.Name))
			select {
			case <-ctx.Done():
				return k8sState{}, ctx.Err()
			case <-time.After(2 * time.Second):
			}
		}
	}
}

// rootMessage is the innermost message of a workflow's failure chain:
// the init's own words, without the SDK's wrappers around them.
func rootMessage(err error) string {
	msg := err.Error()
	for e := err; e != nil; e = errors.Unwrap(e) {
		var app *temporal.ApplicationError
		if errors.As(e, &app) {
			msg = app.Message()
		}
	}
	return msg
}

// manifestOf flattens the typed object into a manifest, deriving
// apiVersion/kind from the client's scheme when TypeMeta is not set by
// hand, and stamping metadata.name from the declared name.
func (c *Client) manifestOf(declaredName string, obj any) (manifest map[string]any, kindKey, name string, err error) {
	var m map[string]any
	switch v := obj.(type) {
	case *unstructured.Unstructured:
		m = v.Object
	case map[string]any:
		m = v
	default:
		converted, cerr := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
		if cerr != nil {
			return nil, "", "", fmt.Errorf("convert %T: %w", obj, cerr)
		}
		m = converted
	}
	u := unstructured.Unstructured{Object: m}
	if u.GetKind() == "" {
		ro, ok := obj.(runtime.Object)
		if !ok {
			return nil, "", "", fmt.Errorf("object %T carries no kind and is not a runtime.Object", obj)
		}
		gvks, _, gerr := c.scheme.ObjectKinds(ro)
		if gerr != nil || len(gvks) == 0 {
			return nil, "", "", fmt.Errorf("no kind for %T: teach the client with WithScheme(provider.AddToScheme): %w", obj, gerr)
		}
		u.SetGroupVersionKind(gvks[0])
	}
	switch u.GetName() {
	case "", declaredName:
		u.SetName(declaredName)
	default:
		return nil, "", "", fmt.Errorf("object %T: metadata.name %q conflicts with the declared name %q — declare the name once, in the Resource call", obj, u.GetName(), declaredName)
	}
	name = declaredName
	if name == "" {
		return nil, "", "", fmt.Errorf("resource needs a name")
	}
	if ns := u.GetNamespace(); ns != "" {
		name = ns + "." + name
	}
	gvk := u.GroupVersionKind()
	kindKey = "k8s." + gvk.Group + "." + gvk.Version + "." + gvk.Kind
	return u.Object, kindKey, name, nil
}

// decodeInto round-trips a manifest into the user's type.
func decodeInto[T any](m map[string]any) (*T, error) {
	if m == nil {
		return nil, nil
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	out := new(T)
	if err := json.Unmarshal(raw, out); err != nil {
		return nil, err
	}
	return out, nil
}
