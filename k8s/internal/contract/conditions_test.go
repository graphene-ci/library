package contract

import "testing"

func TestRefusals(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		in   []Condition
		want string
	}{
		{"nothing yet", nil, ""},
		{"the ordinary course", []Condition{{Type: "Synced", Status: "True"}, {Type: "Ready", Status: "False", Reason: "Creating"}}, ""},
		{"a refusal among them", []Condition{{Type: "Synced", Status: "True", Message: "fine"}, {Type: "LastAsyncOperation", Status: "False", Reason: "ApplyFailure", Message: "not enough resources"}, {Type: "Ready", Status: "False", Reason: "Creating"}},
			"LastAsyncOperation=False (ApplyFailure: not enough resources)"},
	} {
		if got := Summary(Refusals(c.in)); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}
