package dockerlib

import (
	"errors"
	"fmt"
	"io"
	"mime"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	promlabels "github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/textparse"

	"github.com/graphene-ci/pipeline/pkg/obs"
)

// scrapeAccept asks for the classic text exposition first: every exporter
// that has it keeps giving the series it always gave. OpenMetrics is for
// a server that speaks nothing else (Trino).
var scrapeAccept = string(expfmt.NewFormat(expfmt.TypeTextPlain)) + ", " + expfmt.OpenMetricsType + ";version=" + expfmt.OpenMetricsVersion_1_0_0 + ";q=0.5"

// isOpenMetrics tells by an answer's Content-Type which parser reads it.
func isOpenMetrics(contentType string) bool {
	media, _, err := mime.ParseMediaType(contentType)
	return err == nil && media == expfmt.OpenMetricsType
}

// openMetricsSeries is scrapeSeries for an OpenMetrics body: the same
// shapes and kinds, bounds and quantiles in the same notation, in the
// exposition's order. _created lines say when a counter started; they are
// not series of the exporter's. Exemplars and the body's own timestamps
// are left out, as the classic reading leaves its timestamps out.
func openMetricsSeries(body []byte, at time.Time) ([]obs.Series, error) {
	var (
		out    []obs.Series
		index  = map[string]int{}
		family string
		typ    model.MetricType
		ls     promlabels.Labels
	)
	p := textparse.NewOpenMetricsParser(body, promlabels.NewSymbolTable(), textparse.WithOMParserSTSeriesSkipped())
	for {
		entry, err := p.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if entry == textparse.EntryType {
			name, t := p.Type()
			family, typ = string(name), t
			continue
		}
		if entry != textparse.EntrySeries {
			continue
		}
		p.Labels(&ls)
		_, _, value := p.Series()
		name := ls.Get(model.MetricNameLabel)
		i, ok := index[name]
		if !ok {
			i = len(out)
			index[name] = i
			out = append(out, obs.Series{Name: name, Kind: openMetricsKind(family, typ, name)})
		}
		add(&out[i], at, value, openMetricsLabels(ls))
	}
	kept := out[:0]
	for _, s := range out {
		if len(s.Points) > 0 {
			kept = append(kept, s)
		}
	}
	return kept, nil
}

// openMetricsKind is a sample's kind by its family's type; a sample no
// type line names states a value.
func openMetricsKind(family string, typ model.MetricType, name string) obs.SeriesKind {
	suffix, ours := strings.CutPrefix(name, family)
	if family == "" || !ours {
		return obs.GaugeSeries
	}
	counts := false
	switch typ {
	case model.MetricTypeCounter:
		counts = suffix == "" || suffix == "_total"
	case model.MetricTypeHistogram:
		counts = suffix == "_bucket" || suffix == "_sum" || suffix == "_count"
	case model.MetricTypeSummary:
		counts = suffix == "_sum" || suffix == "_count"
	case model.MetricTypeGauge, model.MetricTypeGaugeHistogram, model.MetricTypeInfo, model.MetricTypeStateset, model.MetricTypeUnknown:
	}
	if counts {
		return obs.CounterSeries
	}
	return obs.GaugeSeries
}

// openMetricsLabels is a sample's labels as attributes. OpenMetrics writes
// a bound as a float ("1.0") where the classic text writes "1".
func openMetricsLabels(ls promlabels.Labels) []obs.KV {
	out := make([]obs.KV, 0, ls.Len())
	ls.Range(func(l promlabels.Label) {
		if l.Name == model.MetricNameLabel {
			return
		}
		value := l.Value
		if l.Name == model.BucketLabel || l.Name == model.QuantileLabel {
			if f, err := strconv.ParseFloat(value, 64); err == nil {
				value = formatFloat(f)
			}
		}
		out = append(out, obs.Str(l.Name, value))
	})
	return out
}

// shownTarget is a target as a log may show it: where, and nothing of how
// to get in. A user, a password and a query — a token rides there as often
// — are for the server alone.
func shownTarget(target string) string {
	u, err := url.Parse(target)
	if err != nil || u.Host == "" {
		return "(not a URL)"
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
}

// errTarget is said without the parser's words: they quote the piece they
// choked on, and that may be the password.
var errTarget = errors.New("target invalid: want http(s)://host[:port]/path")

// withoutURL is a request's failure without the URL net/http puts in front
// of it.
func withoutURL(err error) error {
	var failed *url.Error
	if errors.As(err, &failed) {
		return failed.Err
	}
	return err
}

// maxExposition bounds one answer; the largest seen is under a megabyte.
const maxExposition = 64 << 20

// errTooLarge ends a reading past maxExposition. The parsers would take a
// silently cut body for the whole of it.
var errTooLarge = fmt.Errorf("the answer is over %d MiB", maxExposition>>20)

// boundedReader fails, rather than ends, past its limit.
type boundedReader struct {
	r    io.Reader
	left int64
}

func (b *boundedReader) Read(p []byte) (int, error) {
	if b.left <= 0 {
		return 0, errTooLarge
	}
	n, err := b.r.Read(p[:min(int64(len(p)), b.left)])
	b.left -= int64(n)
	return n, err
}
