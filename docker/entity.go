// The durable half of dockerlib: containers, volumes, and networks are
// ENTITY RECORDS — owned in the tree, cascaded, transferable to a
// stand — whose lifecycle activities run on the machine's own
// (agent × run) executor. The executor lives while these records do.
package dockerlib

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"github.com/docker/docker/api/types/volume"
	"github.com/graphene-ci/library/docker/internal/contract"
	"github.com/graphene-ci/temporal-entity/pkg/entclient"
	"github.com/graphene-ci/temporal-entity/pkg/entdefine"
	entity "github.com/graphene-ci/temporal-entity/pkg/entity"
	temporalactivity "go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/graphene-ci/pipeline/pkg/flow/ownership"
	"github.com/graphene-ci/pipeline/pkg/leak"
	"github.com/graphene-ci/pipeline/pkg/pipeline"
	"github.com/graphene-ci/pipeline/pkg/ref"
	"github.com/graphene-ci/pipeline/pkg/wire"
)

// Entity kinds.
const (
	ContainerKind entity.KindName = "docker"
	VolumeKind    entity.KindName = "docker-volume"
	NetworkKind   entity.KindName = "docker-network"
)

// containerSpec is the container entity's desired state.
type containerSpec = contract.ContainerSpec

type containerState struct {
	Info Info `json:"info"`
	// Name is the container's name on the machine, recorded at init
	// BEFORE the create runs — so finalize can remove even a container an
	// interrupted init created (by name) but never reported an Id for.
	// runActivity names the container by spec.Name; docker removes by name
	// or id alike, so removing by name covers both the ready record and
	// the mid-create leak. There is no reaper for library containers on a
	// user's machine (only for managed run containers on the server), so a
	// missed remove on a persistent machine leaks forever.
	Name string `json:"name,omitempty"`
	// Status is what the last observation beat saw; a transition is
	// logged the moment it is noticed.
	Status string `json:"status,omitempty"`
	// ObservedUnixNano is the log window's low edge.
	ObservedUnixNano int64 `json:"observedUnixNano,omitempty"`
	// Scrape and ScrapeEvery mirror the spec's metrics endpoint and step
	// for the scraper.
	Scrape      string        `json:"scrape,omitempty"`
	ScrapeEvery time.Duration `json:"scrapeEvery,omitempty"`
	ownership.State
}

type volumeSpec struct {
	Options volume.CreateOptions `json:"options"`
	Owner   ref.OwnerRef         `json:"owner,omitempty"`
}

type volumeState struct {
	Info VolumeInfo `json:"info"`
	// Name is the volume name recorded at init before the ensure runs, so
	// finalize removes even a volume an interrupted init created but never
	// reported. See containerState.Name.
	Name string `json:"name,omitempty"`
	ownership.State
}

type networkSpec struct {
	Spec  NetworkSpec  `json:"spec"`
	Owner ref.OwnerRef `json:"owner,omitempty"`
}

type networkState struct {
	Info NetworkInfo `json:"info"`
	// Name is the network name recorded at init before the ensure runs, so
	// finalize removes even a network an interrupted init created but never
	// reported. See containerState.Name.
	Name string `json:"name,omitempty"`
	ownership.State
}

func entityActivityCtx(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute,
		HeartbeatTimeout:    time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    time.Minute,
		},
	})
}

// boundedRemoveCtx bounds a teardown remove: retries ride out a
// transient daemon blip, but ScheduleToCloseTimeout caps the total so a
// permanently-unreachable daemon (the machine going away) cannot wedge the
// cascade — the finalize then gives up and lets the record go. Shared by
// container, volume and network finalize.
func boundedRemoveCtx(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    time.Minute,
		ScheduleToCloseTimeout: 2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    15 * time.Second,
		},
	})
}

// drainCtx bounds the last read before a remove: one attempt, a little
// over the activity's own bound — the teardown does not wait on it.
func drainCtx(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: drainTimeout + 5*time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
}

func containerDef() *entdefine.Definition[containerSpec, containerState] {
	def := entdefine.New[containerSpec, containerState](ContainerKind,
		entdefine.WithSearchAttributes[containerSpec, containerState](true),
		entdefine.WithInit[containerSpec, containerState](func(ctx workflow.Context, spec containerSpec) (containerState, error) {
			var st containerState
			// Flows BEFORE Init: Init mirrors the ownership state — owner and
			// edges — into visibility, and a listing draws the topology
			// from that mirror.
			st.Flows = spec.Flows
			if spec.Owner != "" {
				ownership.Init(ctx, &st.State, spec.Owner)
			}
			st.Scrape, st.ScrapeEvery = spec.Scrape, spec.ScrapeEvery
			st.Name = spec.Name // recorded BEFORE create, so a cancel mid-create still finalizes
			err := workflow.ExecuteActivity(entityActivityCtx(ctx), runActivityName,
				Spec{Name: spec.Name, Config: spec.Config, Host: spec.Host}).Get(ctx, &st.Info)
			if err != nil {
				return st, err
			}
			// From its first line: the executor follows the container's
			// log as a stream and scrapes its metrics at their own step,
			// not at the next beat.
			_ = workflow.ExecuteActivity(entityActivityCtx(ctx), followActivityName, observeRequest{
				Id: st.Info.Id, Entity: workflow.GetInfo(ctx).WorkflowExecution.ID,
				Scrape: st.Scrape, ScrapeEvery: st.ScrapeEvery,
			}).Get(ctx, nil)
			st.Status = "running"
			return st, nil
		}),
		entdefine.WithFinalize[containerSpec, containerState](func(ctx workflow.Context, st *containerState) error {
			// Remove by NAME, not id: a cancel that cut init mid-create left
			// no Id in state, yet runActivity may already have created the
			// container by name — removing by name reaps that leak too (there
			// is no reaper for library containers on a user's machine). An id
			// is a valid remove target as well, so name covers the ready case.
			target := st.Name
			if target == "" {
				target = st.Info.Id
			}
			if target == "" {
				return nil // no name and no id — nothing was ever created
			}
			// BOUNDED and BEST-EFFORT. A transient daemon blip is retried
			// (boundedRemoveCtx caps the retries so it cannot wedge the whole
			// run's teardown forever), but if the daemon stays unreachable —
			// the machine is being torn down under us, the container dies with
			// it — we log and let the record go. A permanent wedge on one
			// container would strand the entire cascade; a rare leak on a
			// surviving machine is the lesser evil.
			// The last words first: what the container wrote after the
			// follower's cursor, and a final sample, before it is gone.
			if st.Info.Id != "" {
				_ = workflow.ExecuteActivity(drainCtx(ctx), drainActivityName, observeRequest{
					Id: st.Info.Id, SinceUnixNano: st.ObservedUnixNano, Scrape: st.Scrape,
					Entity: workflow.GetInfo(ctx).WorkflowExecution.ID,
				}).Get(ctx, nil)
			}
			if err := workflow.ExecuteActivity(boundedRemoveCtx(ctx), removeActivityName, target).Get(ctx, nil); err != nil {
				leak.Report(ctx, err)
			}
			return nil
		}),
		// The record's own telemetry: each beat ships the container's
		// log lines, a stats sample, and any status transition — the
		// executor's obs interceptor stamps it all with THIS record's
		// reference.
		entdefine.WithReconcileEvery[containerSpec, containerState](observeEvery, func(ctx workflow.Context, ec *entdefine.Ctx[containerSpec, containerState]) error {
			st := ec.State()
			if st.Info.Id == "" {
				return nil
			}
			var res observeResult
			if err := workflow.ExecuteActivity(entityActivityCtx(ctx), observeActivityName, observeRequest{
				Id: st.Info.Id, SinceUnixNano: st.ObservedUnixNano, PrevStatus: st.Status, Scrape: st.Scrape, ScrapeEvery: st.ScrapeEvery,
				Entity: workflow.GetInfo(ctx).WorkflowExecution.ID,
			}).Get(ctx, &res); err != nil {
				return nil //nolint:nilerr // observation must never kill the record
			}
			st.Status, st.ObservedUnixNano = res.Status, res.LastLogUnixNano
			return nil
		}),
	)
	ownership.Register(def, func(s *containerState) *ownership.State { return &s.State })
	return def
}

func volumeDef() *entdefine.Definition[volumeSpec, volumeState] {
	def := entdefine.New[volumeSpec, volumeState](VolumeKind,
		entdefine.WithSearchAttributes[volumeSpec, volumeState](true),
		entdefine.WithInit[volumeSpec, volumeState](func(ctx workflow.Context, spec volumeSpec) (volumeState, error) {
			var st volumeState
			if spec.Owner != "" {
				ownership.Init(ctx, &st.State, spec.Owner)
			}
			st.Name = spec.Options.Name // recorded BEFORE ensure, so a cancel mid-create still finalizes
			err := workflow.ExecuteActivity(entityActivityCtx(ctx), volumeEnsureActivityName, spec.Options).Get(ctx, &st.Info)
			return st, err
		}),
		entdefine.WithFinalize[volumeSpec, volumeState](func(ctx workflow.Context, st *volumeState) error {
			target := st.Name
			if target == "" {
				target = st.Info.Name
			}
			if target == "" {
				return nil
			}
			// BOUNDED and BEST-EFFORT — same reasoning as the container finalize.
			if err := workflow.ExecuteActivity(boundedRemoveCtx(ctx), volumeRemoveActivityName, target).Get(ctx, nil); err != nil {
				leak.Report(ctx, err)
			}
			return nil
		}),
	)
	ownership.Register(def, func(s *volumeState) *ownership.State { return &s.State })
	return def
}

func networkDef() *entdefine.Definition[networkSpec, networkState] {
	def := entdefine.New[networkSpec, networkState](NetworkKind,
		entdefine.WithSearchAttributes[networkSpec, networkState](true),
		entdefine.WithInit[networkSpec, networkState](func(ctx workflow.Context, spec networkSpec) (networkState, error) {
			var st networkState
			if spec.Owner != "" {
				ownership.Init(ctx, &st.State, spec.Owner)
			}
			st.Name = spec.Spec.Name // recorded BEFORE ensure, so a cancel mid-create still finalizes
			err := workflow.ExecuteActivity(entityActivityCtx(ctx), networkEnsureActivityName, spec.Spec).Get(ctx, &st.Info)
			return st, err
		}),
		entdefine.WithFinalize[networkSpec, networkState](func(ctx workflow.Context, st *networkState) error {
			target := st.Name
			if target == "" {
				target = st.Info.Name
			}
			if target == "" {
				return nil
			}
			// BOUNDED and BEST-EFFORT — same reasoning as the container finalize.
			if err := workflow.ExecuteActivity(boundedRemoveCtx(ctx), networkRemoveActivityName, target).Get(ctx, nil); err != nil {
				leak.Report(ctx, err)
			}
			return nil
		}),
	)
	ownership.Register(def, func(s *networkState) *ownership.State { return &s.State })
	return def
}

// declareRequest asks the declare activity for one docker entity.
type declareRequest = contract.DeclareRequest

const declareActivityName = contract.DeclareActivity

type definitions struct {
	container *entdefine.Definition[containerSpec, containerState]
	volume    *entdefine.Definition[volumeSpec, volumeState]
	network   *entdefine.Definition[networkSpec, networkState]
}

// recordEntities records definitions once per pipeline preparation.
func recordEntities(ctx pipeline.Context) {
	if ctx.RecordOnce("docker.entities") {
		recordEntitiesOnce(ctx)
	}
}

func recordEntitiesOnce(ctx pipeline.Context) {
	// Full dictionary entries: the installation's kind records learn
	// what a declaration looks like and which dimensions each kind
	// serves — all five: the observation beat and the executor's obs
	// interceptor emit under the record's own reference.
	allDims := []string{"state", "events", "logs", "metrics", "traces"}
	ctx.RecordKindInfo(string(ContainerKind),
		"a docker container on the agent's machine", reflect.TypeOf(containerSpec{}), allDims)
	ctx.RecordKindInfo(string(VolumeKind),
		"a docker volume on the agent's machine", reflect.TypeOf(volumeSpec{}), allDims)
	ctx.RecordKindInfo(string(NetworkKind),
		"a docker network on the agent's machine", reflect.TypeOf(networkSpec{}), allDims)
	ctx.RecordActivity(runActivityName, runActivity)
	ctx.RecordActivity(observeActivityName, observeActivity)
	ctx.RecordActivity(removeActivityName, removeActivity)
	ctx.RecordActivity(followActivityName, followActivity)
	ctx.RecordActivity(drainActivityName, drainActivity)
	ctx.RecordActivity(volumeEnsureActivityName, volumeEnsureActivity)
	ctx.RecordActivity(volumeRemoveActivityName, volumeRemoveActivity)
	ctx.RecordActivity(networkEnsureActivityName, networkEnsureActivity)
	ctx.RecordActivity(networkRemoveActivityName, networkRemoveActivity)
	declared := definitions{container: containerDef(), volume: volumeDef(), network: networkDef()}
	ctx.RecordWorker(func(w worker.Worker, cl client.Client) error {
		// The log follower and the metrics scraper of this process,
		// started with its worker.
		startObservers.Do(func() {
			go logs.run()
			go scrapes.run()
		})
		if err := declared.container.Register(w); err != nil {
			return err
		}
		if err := declared.volume.Register(w); err != nil {
			return err
		}
		if err := declared.network.Register(w); err != nil {
			return err
		}
		w.RegisterActivityWithOptions(makeDeclare(cl, declared), temporalactivity.RegisterOptions{Name: declareActivityName})
		w.RegisterActivityWithOptions(func(ctx context.Context, name string) (Info, error) {
			st, err := pipeline.AwaitRecord(ctx, entclient.Bind(declared.container, cl, temporalactivity.GetInfo(ctx).TaskQueue), string(ContainerKind), entity.ResourceID(name))
			return st.Info, err
		}, temporalactivity.RegisterOptions{Name: attachActivityName})
		return nil
	})
}

// attachActivityName recognizes an existing container record.
const attachActivityName = "docker.attach"

// AttachContainer recognizes a container record that EXISTS — one a stand
// keeps between runs (a database deployed once, used by many) — and never
// creates it: a missing or departing record fails the handle. The run does
// not own what it attaches; the record's own owner decides its life.
// agent is a machine of this run that executes the lookup.
func AttachContainer(ctx pipeline.Context, agent pipeline.Agent, name string) pipeline.Attached[Info] {
	if ctx.Recording() {
		recordEntities(ctx)
		ctx.RecordStep("attach", string(ContainerKind)+"/"+name, string(agent.AgentId()), "foreign")
		return pipeline.NewAttached[Info](ctx, nil)
	}
	return pipeline.NewAttached[Info](ctx, pipeline.DispatchOnAgent(ctx, agent.AgentId(), dockerActivityOptions(), attachActivityName, name))
}

// makeDeclare builds the declare activity: create (or attach to) the
// entity ON THIS EXECUTOR'S OWN QUEUE and wait for readiness. The
// record then owns the executor's lifetime, not the other way around.
func makeDeclare(cl client.Client, declared definitions) func(context.Context, declareRequest) (json.RawMessage, error) {
	return func(ctx context.Context, req declareRequest) (json.RawMessage, error) {
		if err := wire.ValidateUserLabels(req.Labels); err != nil {
			return nil, err
		}
		queue := temporalactivity.GetInfo(ctx).TaskQueue
		labels := map[string]string{}
		for k, v := range req.Labels {
			labels[k] = v
		}
		if req.RunId != "" {
			labels["graphene.io/run"] = req.RunId
		}
		switch req.Kind {
		case ContainerKind:
			var spec containerSpec
			if err := json.Unmarshal(req.Spec, &spec); err != nil {
				return nil, err
			}
			return declareOne(ctx, entclient.Bind(declared.container, cl, queue), string(ContainerKind), req.Name, spec, labels,
				func(st containerState) any { return st.Info })
		case VolumeKind:
			var spec volumeSpec
			if err := json.Unmarshal(req.Spec, &spec); err != nil {
				return nil, err
			}
			return declareOne(ctx, entclient.Bind(declared.volume, cl, queue), string(VolumeKind), req.Name, spec, labels,
				func(st volumeState) any { return st.Info })
		case NetworkKind:
			var spec networkSpec
			if err := json.Unmarshal(req.Spec, &spec); err != nil {
				return nil, err
			}
			return declareOne(ctx, entclient.Bind(declared.network, cl, queue), string(NetworkKind), req.Name, spec, labels,
				func(st networkState) any { return st.Info })
		default:
			return nil, fmt.Errorf("unknown docker entity kind %q", req.Kind)
		}
	}
}

// declareOne is the create-and-wait shared by the three kinds.
func declareOne[Spec, State any](ctx context.Context, cl *entclient.Client[Spec, State], kind, name string, spec Spec, labels map[string]string, out func(State) any) (json.RawMessage, error) {
	rid := entity.ResourceID(name)
	if _, err := cl.CreateOrAttach(ctx, rid, spec, entclient.WithLabels(labels)); err != nil {
		return nil, err
	}
	// An existing record keeps its spec: a different one is refused, not
	// silently ignored.
	if desc, err := cl.Describe(ctx, rid); err == nil {
		if err := pipeline.CheckRedeclare(kind, name, desc.Spec, spec); err != nil {
			return nil, err
		}
	}
	for {
		desc, err := cl.Describe(ctx, rid)
		if err != nil {
			return nil, err
		}
		switch desc.Phase {
		case entity.PhaseReady:
			return json.Marshal(out(desc.State))
		case entity.PhaseCreateFailed:
			return nil, fmt.Errorf("%s failed to converge", name)
		case entity.PhaseDeleting, entity.PhaseDeleted, entity.PhaseDeleteFailed:
			return nil, fmt.Errorf("%s is going away (phase %s)", name, desc.Phase)
		case entity.PhaseCreating:
			// keep polling
		}
		temporalactivity.RecordHeartbeat(ctx, desc.Progress(kind+"/"+name))
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// planOpts renders the constructor's options for the PLAN as they will
// resolve at run time: an owned agent handle becomes the parent.
func planOpts(agent pipeline.Agent, opts []pipeline.ResourceOption) []pipeline.ResourceOption {
	if h, ok := agent.(pipeline.Handle); ok {
		return append([]pipeline.ResourceOption{pipeline.Parent(h)}, opts...)
	}
	return opts
}
