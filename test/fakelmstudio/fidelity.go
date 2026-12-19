package fakelmstudio

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Fidelity comparison for fixture replay verification.
//
// Two standards are offered because the tests need two different things. CompareKeys answers "is the shape the same" (no key added, dropped
// or renamed) and is deliberately blind to values and to array length.
// CompareValues answers "is the payload the same" (byte-identical outside
// the volatile allowlist) and checks both.

// DefaultVolatileFields lists paths whose values legitimately differ between
// two otherwise identical responses. Array indices are written as `[]`.
//
// Anything not on this list is held to exact equality, so the list is kept as
// short as the evidence justifies. A field is only volatile if the node itself
// varies it; a field the proxy rewrites is a proxy change, not volatility, and
// must fail the comparison so it gets recorded.
var DefaultVolatileFields = []string{
	// Completion ids are freshly generated per request.
	"id",
	// Unix second stamp; two calls can straddle a second boundary.
	"created",
	// LM Studio reports per-request timing here. Present but empty in the
	// recorded fixture, and not something a proxy should be judged on.
	"stats",
}

// Options tunes a comparison.
type Options struct {
	// VolatileFields defaults to DefaultVolatileFields when nil. Pass an empty
	// non-nil slice to compare everything.
	VolatileFields []string
}

func (o Options) volatile() map[string]bool {
	fields := o.VolatileFields
	if fields == nil {
		fields = DefaultVolatileFields
	}
	set := make(map[string]bool, len(fields))
	for _, f := range fields {
		set[f] = true
	}
	return set
}

// Difference is one discrepancy found during comparison.
type Difference struct {
	Want any
	Got  any
	Path string
	Kind string
}

const (
	// KindMissing means the path is in the reference but not the subject.
	KindMissing = "missing"
	// KindExtra means the path is in the subject but not the reference.
	KindExtra = "extra"
	// KindType means the path exists in both but holds different JSON types.
	KindType = "type"
	// KindValue means the path exists in both with the same type but different values.
	KindValue = "value"
	// KindLength means two arrays differ in length.
	KindLength = "length"
)

// Report is the outcome of a comparison.
type Report struct {
	Differences []Difference
}

// OK reports whether the subject matched the reference.
func (r Report) OK() bool { return len(r.Differences) == 0 }

// Fields lists the distinct paths that differed, which is what a failure
// message should name so a regression points at the offending field.
func (r Report) Fields() []string {
	seen := make(map[string]bool, len(r.Differences))
	out := make([]string, 0, len(r.Differences))
	for _, d := range r.Differences {
		if !seen[d.Path] {
			seen[d.Path] = true
			out = append(out, d.Path)
		}
	}
	sort.Strings(out)
	return out
}

func (r Report) String() string {
	if r.OK() {
		return "no differences"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%d difference(s):", len(r.Differences))
	for _, d := range r.Differences {
		switch d.Kind {
		case KindMissing:
			fmt.Fprintf(&b, "\n  %s: %s (expected %v)", d.Path, d.Kind, d.Want)
		case KindExtra:
			fmt.Fprintf(&b, "\n  %s: %s (unexpected %v)", d.Path, d.Kind, d.Got)
		default:
			fmt.Fprintf(&b, "\n  %s: %s (want %v, got %v)", d.Path, d.Kind, d.Want, d.Got)
		}
	}
	return b.String()
}

// CompareKeys checks that two JSON documents have the same set of keys, with no
// key added, dropped or renamed at any depth. Values are ignored and array
// indices are collapsed, so a list of three models and a list of one compare
// equal as long as the element shape matches.
func CompareKeys(want, got []byte, opts Options) (Report, error) {
	w, g, err := decodePair(want, got)
	if err != nil {
		return Report{}, err
	}

	wantKeys := collectKeys(w, "")
	gotKeys := collectKeys(g, "")

	var rep Report
	for _, k := range sortedKeys(wantKeys) {
		if !gotKeys[k] {
			rep.Differences = append(rep.Differences, Difference{Path: k, Kind: KindMissing, Want: "key present"})
		}
	}
	for _, k := range sortedKeys(gotKeys) {
		if !wantKeys[k] {
			rep.Differences = append(rep.Differences, Difference{Path: k, Kind: KindExtra, Got: "key present"})
		}
	}
	return rep, nil
}

// CompareValues checks two JSON documents for full equality, skipping paths on
// the volatile allowlist.
func CompareValues(want, got []byte, opts Options) (Report, error) {
	w, g, err := decodePair(want, got)
	if err != nil {
		return Report{}, err
	}
	var rep Report
	compareNode(w, g, "", opts.volatile(), &rep)
	return rep, nil
}

func decodePair(want, got []byte) (w, g any, err error) {
	if err = json.Unmarshal(want, &w); err != nil {
		return nil, nil, fmt.Errorf("reference is not valid JSON: %w", err)
	}
	if err = json.Unmarshal(got, &g); err != nil {
		return nil, nil, fmt.Errorf("subject is not valid JSON: %w", err)
	}
	return w, g, nil
}

// collectKeys walks a document producing canonical paths with array indices
// collapsed to `[]`.
func collectKeys(node any, path string) map[string]bool {
	out := make(map[string]bool)
	var walk func(any, string)
	walk = func(n any, p string) {
		switch v := n.(type) {
		case map[string]any:
			for k, child := range v {
				child, k := child, k
				cp := k
				if p != "" {
					cp = p + "." + k
				}
				out[cp] = true
				walk(child, cp)
			}
		case []any:
			for _, child := range v {
				walk(child, p+"[]")
			}
		}
	}
	walk(node, path)
	return out
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func compareNode(want, got any, path string, volatile map[string]bool, rep *Report) {
	if volatile[canonical(path)] {
		return
	}

	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			rep.Differences = append(rep.Differences, Difference{Path: pathOrRoot(path), Kind: KindType, Want: "object", Got: jsonType(got)})
			return
		}
		for _, k := range sortedMapKeys(w) {
			cp := join(path, k)
			gv, present := g[k]
			if !present {
				if !volatile[canonical(cp)] {
					rep.Differences = append(rep.Differences, Difference{Path: cp, Kind: KindMissing, Want: w[k]})
				}
				continue
			}
			compareNode(w[k], gv, cp, volatile, rep)
		}
		for _, k := range sortedMapKeys(g) {
			if _, present := w[k]; !present {
				cp := join(path, k)
				if !volatile[canonical(cp)] {
					rep.Differences = append(rep.Differences, Difference{Path: cp, Kind: KindExtra, Got: g[k]})
				}
			}
		}

	case []any:
		g, ok := got.([]any)
		if !ok {
			rep.Differences = append(rep.Differences, Difference{Path: pathOrRoot(path), Kind: KindType, Want: "array", Got: jsonType(got)})
			return
		}
		if len(w) != len(g) {
			rep.Differences = append(rep.Differences, Difference{Path: pathOrRoot(path), Kind: KindLength, Want: len(w), Got: len(g)})
			return
		}
		for i := range w {
			compareNode(w[i], g[i], fmt.Sprintf("%s[%d]", path, i), volatile, rep)
		}

	default:
		if jsonType(want) != jsonType(got) {
			rep.Differences = append(rep.Differences, Difference{Path: pathOrRoot(path), Kind: KindType, Want: jsonType(want), Got: jsonType(got)})
			return
		}
		if want != got {
			rep.Differences = append(rep.Differences, Difference{Path: pathOrRoot(path), Kind: KindValue, Want: want, Got: got})
		}
	}
}

func sortedMapKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func join(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func pathOrRoot(path string) string {
	if path == "" {
		return "$"
	}
	return path
}

// canonical collapses concrete array indices so allowlist entries can be
// written once as `choices[].message.content`.
func canonical(path string) string {
	var b strings.Builder
	for i := 0; i < len(path); i++ {
		if path[i] != '[' {
			b.WriteByte(path[i])
			continue
		}
		end := strings.IndexByte(path[i:], ']')
		if end < 0 {
			b.WriteByte(path[i])
			continue
		}
		b.WriteString("[]")
		i += end
	}
	return b.String()
}

func jsonType(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "bool"
	case float64:
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	default:
		return fmt.Sprintf("%T", v)
	}
}

// LoadFixture reads a fixture by name from the default fixture directory.
func LoadFixture(name string) ([]byte, error) {
	return os.ReadFile(filepath.Join(FixtureDir(), name))
}

// SSEEvent is one parsed event from a stream transcript.
type SSEEvent struct {
	Raw  string
	Data string
	Done bool
}

// ParseSSEStream splits a transcript into events and flags the terminal
// `data: [DONE]` sentinel that an OpenAI client relies on.
func ParseSSEStream(raw string) []SSEEvent {
	events := parseSSE(raw)
	out := make([]SSEEvent, 0, len(events))
	for _, ev := range events {
		e := SSEEvent{Raw: ev}
		for _, line := range strings.Split(ev, "\n") {
			if after, ok := strings.CutPrefix(line, "data: "); ok {
				e.Data = after
			}
		}
		e.Done = e.Data == "[DONE]"
		out = append(out, e)
	}
	return out
}

// CompareSSEStreams checks that two transcripts carry the same event shapes in
// the same order and both terminate with `data: [DONE]`.
func CompareSSEStreams(want, got string, opts Options) Report {
	we := ParseSSEStream(want)
	ge := ParseSSEStream(got)

	var rep Report
	if len(we) != len(ge) {
		rep.Differences = append(rep.Differences, Difference{Path: "$events", Kind: KindLength, Want: len(we), Got: len(ge)})
		return rep
	}
	for i := range we {
		path := fmt.Sprintf("$events[%d]", i)
		if we[i].Done != ge[i].Done {
			rep.Differences = append(rep.Differences, Difference{Path: path, Kind: KindValue, Want: we[i].Data, Got: ge[i].Data})
			continue
		}
		if we[i].Done {
			continue
		}
		sub, err := CompareValues([]byte(we[i].Data), []byte(ge[i].Data), opts)
		if err != nil {
			rep.Differences = append(rep.Differences, Difference{Path: path, Kind: KindType, Want: "json", Got: err.Error()})
			continue
		}
		for _, d := range sub.Differences {
			d.Path = path + "." + d.Path
			rep.Differences = append(rep.Differences, d)
		}
	}
	return rep
}
