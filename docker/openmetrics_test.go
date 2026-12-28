package dockerlib

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/graphene-ci/pipeline/pkg/obs"
)

// flat renders series as "name{labels} value kind" lines.
func flat(series []obs.Series) []string {
	kinds := map[obs.SeriesKind]string{obs.GaugeSeries: "gauge", obs.CounterSeries: "counter"}
	var out []string
	for _, s := range series {
		for _, p := range s.Points {
			var ls []string
			for _, kv := range p.Attrs {
				ls = append(ls, string(kv.Key)+"="+kv.Value.AsString())
			}
			out = append(out, s.Name+"{"+strings.Join(ls, ",")+"} "+formatFloat(p.Value)+" "+kinds[s.Kind])
		}
	}
	return out
}

// OpenMetrics is shaped as the classic text is, so a server's series do
// not depend on which of the two it speaks.
func TestOpenMetricsSeries(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, body string
		want       []string
		fails      bool
	}{
		{name: "counter with _total, _created is not a series",
			body: "# TYPE foo counter\nfoo_total{a=\"b\"} 3\nfoo_created{a=\"b\"} 1.7e9\n# EOF\n",
			want: []string{"foo_total{a=b} 3 counter"}},
		{name: "counter without _total, as Trino names them",
			body: "# TYPE foo counter\nfoo 3\n# EOF\n", want: []string{"foo{} 3 counter"}},
		{name: "gauge with a unit and a fractional timestamp",
			body: "# TYPE t_seconds gauge\n# UNIT t_seconds seconds\nt_seconds 1.5 1700000000.123\n# EOF\n",
			want: []string{"t_seconds{} 1.5 gauge"}},
		{name: "histogram with an exemplar, bounds in the classic notation",
			body: "# TYPE h histogram\nh_bucket{le=\"1.0\"} 1 # {trace_id=\"a\"} 0.5\nh_bucket{le=\"+Inf\"} 2\nh_sum 0.5\nh_count 2\n# EOF\n",
			want: []string{"h_bucket{le=1} 1 counter", "h_bucket{le=+Inf} 2 counter", "h_sum{} 0.5 counter", "h_count{} 2 counter"}},
		{name: "gauge histogram",
			body: "# TYPE g gaugehistogram\ng_bucket{le=\"+Inf\"} 2\ng_gsum 5\ng_gcount 2\n# EOF\n",
			want: []string{"g_bucket{le=+Inf} 2 gauge", "g_gsum{} 5 gauge", "g_gcount{} 2 gauge"}},
		{name: "summary, a NaN quantile is not a reading",
			body: "# TYPE s summary\ns{quantile=\"0.5\"} NaN\ns{quantile=\"0.90\"} 7\ns_sum 9\ns_count 3\n# EOF\n",
			want: []string{"s{quantile=0.9} 7 gauge", "s_sum{} 9 counter", "s_count{} 3 counter"}},
		{name: "info, and a sample no type names",
			body: "# TYPE build info\nbuild_info{v=\"1\"} 1\n# TYPE c counter\nc_total 1\nstray 4\n# EOF\n",
			want: []string{"build_info{v=1} 1 gauge", "c_total{} 1 counter", "stray{} 4 gauge"}},
		{name: "a body cut short", body: "# TYPE g gauge\ng 1\n", fails: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			at := time.Now()
			got, err := openMetricsSeries([]byte(c.body), at)
			if c.fails {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, c.want, flat(got))
			for _, s := range got {
				require.Equal(t, at, s.Points[0].At)
			}
		})
	}
}

// The classic text stays the first choice, OpenMetrics is taken from a
// server that has nothing else, and the answer's own type picks the parser.
func TestReadExpositionNegotiates(t *testing.T) {
	t.Parallel()
	const classic, open = "# TYPE foo_total counter\nfoo_total 3\n", "# TYPE foo counter\nfoo_total 3\n# EOF\n"
	for _, c := range []struct {
		name   string
		speaks string
	}{
		{name: "both", speaks: "text/plain"},
		{name: "openmetrics only", speaks: "application/openmetrics-text"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				accept := r.Header.Get("Accept")
				if !strings.HasPrefix(accept, "text/plain") || !strings.Contains(accept, c.speaks) {
					w.WriteHeader(http.StatusNotAcceptable)
					return
				}
				if c.speaks == "text/plain" {
					w.Header().Set("Content-Type", "text/plain; version=0.0.4")
					_, _ = w.Write([]byte(classic))
					return
				}
				w.Header().Set("Content-Type", "application/openmetrics-text;charset=utf-8;version=1.0.0")
				_, _ = w.Write([]byte(open))
			}))
			defer srv.Close()
			got, err := readExposition(context.Background(), srv.URL)
			require.NoError(t, err)
			require.Equal(t, []string{"foo_total{} 3 counter"}, flat(got))
		})
	}
}

// A target may carry the user its server asks for; a password in it goes
// to the server and never to a log or an error.
func TestScrapeTargetCredentials(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, pass, ok := r.BasicAuth(); !ok || user != "graphene" || pass != "hunter2" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte("g 1\n"))
	}))
	target := strings.Replace(srv.URL, "http://", "http://graphene:hunter2@", 1)
	got, err := readExposition(context.Background(), target)
	require.NoError(t, err)
	require.Equal(t, []string{"g{} 1 gauge"}, flat(got))
	require.NotContains(t, shownTarget(target), "hunter2")
	srv.Close()
	_, err = readExposition(context.Background(), target)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "hunter2")

	for _, bad := range []string{
		strings.Replace(target, "127.0.0.1", "bad host", 1), "http://graphene:hun%zzter2@localhost/", "http://graphene:hunter2@localhost:port2/",
		"graphene:hunter2@localhost", "ftp://graphene:hunter2@localhost/", target + "/m?token=hunter2",
	} {
		_, err = readExposition(context.Background(), bad)
		require.Error(t, err, bad)
		for _, secret := range []string{"hunter2", "hun%zz", "%zz", "ter2", "port2"} {
			require.NotContains(t, err.Error(), secret, bad)
			if secret != "port2" { // a port is no secret
				require.NotContains(t, shownTarget(bad), secret, bad)
			}
		}
	}
	require.Equal(t, "http://localhost:9187/metrics", shownTarget("http://u:p@localhost:9187/metrics?token=x#y"))
}

// An answer without an end is refused, in either format, not read into
// memory and not taken for a shorter one.
func TestScrapeAnswerIsBounded(t *testing.T) {
	t.Parallel()
	for _, contentType := range []string{"text/plain; version=0.0.4", "application/openmetrics-text; version=1.0.0"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", contentType)
			line := []byte("# " + strings.Repeat("x", 1<<20-3) + "\n")
			for {
				if _, err := w.Write(line); err != nil {
					return
				}
			}
		}))
		_, err := readExposition(context.Background(), srv.URL)
		require.ErrorContains(t, err, "over 64 MiB", contentType)
		srv.Close()
	}
}

// The real Trino, opt-in: GRAPHENE_TRINO_IT=<image>. It speaks OpenMetrics
// only and asks for a user.
func TestScrapeTrino(t *testing.T) {
	image := os.Getenv("GRAPHENE_TRINO_IT")
	if image == "" {
		t.Skip("set GRAPHENE_TRINO_IT=trinodb/trino:484 to run against a real Trino")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "run", "-d", "--rm", "-p", "127.0.0.1:0:8080", image).Output() //nolint:gosec // the test drives the docker CLI with its own image
	require.NoError(t, err)
	id := strings.TrimSpace(string(out))
	t.Cleanup(func() { _ = exec.Command("docker", "stop", id).Run() })         //nolint:gosec // stops the container this test started
	out, err = exec.CommandContext(ctx, "docker", "port", id, "8080").Output() //nolint:gosec // the id is docker's own answer
	require.NoError(t, err)
	addr := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
	var got []obs.Series
	require.Eventually(t, func() bool {
		got, err = readExposition(ctx, "http://graphene:@"+addr+"/metrics")
		return err == nil
	}, 2*time.Minute, time.Second, "last error: %v", err)
	kinds := map[obs.SeriesKind]int{}
	for _, s := range got {
		kinds[s.Kind]++
	}
	t.Logf("%d series: %d gauges, %d counters", len(got), kinds[obs.GaugeSeries], kinds[obs.CounterSeries])
	require.Greater(t, len(got), 1000)
	require.NotZero(t, kinds[obs.CounterSeries])
}
