package k8slib

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/graphene-ci/library/k8s/internal/contract"
)

// The probe is the record's check. Judged — by the caller that waits for
// the object to converge — it applies the kind's knowledge where the
// object is and carries the verdict and the conditions that changed.
// Unjudged — a tick's or a finalizer's — it says whether the object is
// there and whether it changed, asks no knowledge of the kind and
// carries no conditions.
func TestProbeAnswersWhatWasAsked(t *testing.T) {
	const reported = "Synced=False (ReconcileError: quota)"
	ready := func(map[string]any) (bool, error) { return true, nil }
	unreadable := func(map[string]any) (bool, error) { return false, errors.New("cannot decode") }
	refused := func(map[string]any) error { return errors.New("quota will not change") }
	for _, tc := range []struct {
		name string
		req  probeRequest
		// The kind's knowledge, when the kind has any, and how many
		// times the probe asked it.
		ready  func(map[string]any) (bool, error)
		failed func(map[string]any) error
		calls  int
		gone   bool
		want   probeResult

		wantObject bool
		wantErr    string
	}{
		{name: "a tick's probe: there and changed, nothing else", req: probeRequest{Seen: "3"},
			ready: unreadable, failed: refused, want: probeResult{Exists: true, Changed: true}},
		{name: "a tick's probe: there and unchanged", req: probeRequest{Seen: "7"},
			want: probeResult{Exists: true}},
		{name: "a finalizer's probe of a broken object asks no knowledge", req: probeRequest{Seen: "7"},
			ready: unreadable, failed: refused, want: probeResult{Exists: true}},
		{name: "gone: nothing to judge", req: probeRequest{Judge: true}, ready: ready, gone: true, want: probeResult{}},
		{name: "judged ready, with the conditions that appeared", req: probeRequest{Judge: true}, ready: ready, calls: 1,
			want: probeResult{Exists: true, Changed: true, Ready: true, Summary: reported, Conditions: quotaConditions()}},
		{name: "judged ready, the conditions already reported", req: probeRequest{Judge: true, Reported: reported},
			ready: ready, calls: 1,
			want: probeResult{Exists: true, Changed: true, Ready: true, Summary: reported}},
		{name: "judged ready and kept", req: probeRequest{Judge: true}, ready: ready, calls: 1, wantObject: true,
			want: probeResult{Exists: true, Changed: true, Ready: true, Summary: reported, Conditions: quotaConditions()}},
		{name: "a kind without its own knowledge is judged by the Ready-condition convention", req: probeRequest{Judge: true},
			want: probeResult{Exists: true, Changed: true, Summary: reported, Conditions: quotaConditions()}},
		{name: "judged failed: said with the conditions, reported or not", req: probeRequest{Judge: true, Reported: reported},
			ready: ready, failed: refused, calls: 2,
			want: probeResult{Exists: true, Changed: true, Summary: reported, Failure: "quota will not change", Conditions: quotaConditions()}},
		{name: "a knowledge that cannot read the object is the probe's error", req: probeRequest{Judge: true},
			ready: unreadable, calls: 1, wantErr: "cannot decode"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			var cfg kindConfig
			if tc.ready != nil {
				ask := tc.ready
				cfg.ready = func(live map[string]any) (bool, error) { calls++; return ask(live) }
			}
			if tc.failed != nil {
				cfg.failed = func(live map[string]any) error { calls++; return tc.failed(live) }
			}
			e := newKind("k8s..v1.ConfigMap", cfg)
			e.live = func(context.Context, probeRequest) (*unstructured.Unstructured, error) {
				if tc.gone {
					return nil, nil
				}
				return &unstructured.Unstructured{Object: quotaObject()}, nil
			}
			if tc.wantObject {
				tc.req.WithObject = true
			}
			got, err := e.probeActivity(context.Background(), tc.req)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
				if tc.wantObject {
					require.Equal(t, quotaObject(), got.Object)
					got.Object = nil
				}
				require.Equal(t, tc.want, got)
			}
			require.Equal(t, tc.calls, calls, "the kind's knowledge is asked only by a judged probe, and only as far as it answers")
		})
	}
}

// quotaObject is an object the controller refused for quota.
func quotaObject() map[string]any {
	return map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "vm", "resourceVersion": "7"},
		"status": map[string]any{"conditions": []any{
			map[string]any{"type": "Synced", "status": "False", "reason": "ReconcileError", "message": "quota"},
		}}}
}

func quotaConditions() []contract.Condition {
	return []contract.Condition{{Type: "Synced", Status: "False", Reason: "ReconcileError", Message: "quota"}}
}
