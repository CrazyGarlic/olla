package fakelmstudio_test

import (
	"slices"
	"testing"

	"github.com/thushan/olla/test/fakelmstudio"
)

// Tests for the volatile-field allowlist and the structural equality standard
// it qualifies.

func TestCompareValuesIgnoresVolatileFields(t *testing.T) {
	a := []byte(`{"id":"chatcmpl-aaa","created":1,"stats":{"tok_per_sec":9.1},"model":"m","choices":[{"index":0}]}`)
	b := []byte(`{"id":"chatcmpl-bbb","created":2,"stats":{},"model":"m","choices":[{"index":0}]}`)

	rep, err := fakelmstudio.CompareValues(a, b, fakelmstudio.Options{})
	if err != nil {
		t.Fatalf("compare: %v", err)
	}
	if !rep.OK() {
		t.Errorf("volatile fields should not be reported: %s", rep)
	}
}

func TestCompareValuesCatchesRealDifferences(t *testing.T) {
	tests := []struct {
		name     string
		a        string
		b        string
		wantPath string
		wantKind string
	}{
		{
			name:     "changed content",
			a:        `{"choices":[{"message":{"content":"Paris"}}]}`,
			b:        `{"choices":[{"message":{"content":"London"}}]}`,
			wantPath: "choices[0].message.content",
			wantKind: fakelmstudio.KindValue,
		},
		{
			name:     "added wrapper field",
			a:        `{"model":"m"}`,
			b:        `{"model":"m","x_olla_wrapped":true}`,
			wantPath: "x_olla_wrapped",
			wantKind: fakelmstudio.KindExtra,
		},
		{
			name:     "dropped field",
			a:        `{"model":"m","usage":{"total_tokens":29}}`,
			b:        `{"model":"m"}`,
			wantPath: "usage",
			wantKind: fakelmstudio.KindMissing,
		},
		{
			name:     "retyped field",
			a:        `{"usage":{"total_tokens":29}}`,
			b:        `{"usage":{"total_tokens":"29"}}`,
			wantPath: "usage.total_tokens",
			wantKind: fakelmstudio.KindType,
		},
		{
			name:     "array length",
			a:        `{"choices":[{"index":0}]}`,
			b:        `{"choices":[{"index":0},{"index":1}]}`,
			wantPath: "choices",
			wantKind: fakelmstudio.KindLength,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rep, err := fakelmstudio.CompareValues([]byte(tt.a), []byte(tt.b), fakelmstudio.Options{})
			if err != nil {
				t.Fatalf("compare: %v", err)
			}
			if rep.OK() {
				t.Fatal("expected a difference, got none")
			}
			if !slices.Contains(rep.Fields(), tt.wantPath) {
				t.Errorf("fields = %v, want to include %q", rep.Fields(), tt.wantPath)
			}
			if rep.Differences[0].Kind != tt.wantKind {
				t.Errorf("kind = %q, want %q", rep.Differences[0].Kind, tt.wantKind)
			}
		})
	}
}

// CompareKeys must be blind to values and to array length, so a router serving
// one model can still be shape-compared against a three-model fixture.
func TestCompareKeysIgnoresValuesAndArrayLength(t *testing.T) {
	fixture := []byte(`{"object":"list","data":[{"id":"a","object":"model","owned_by":"organization_owner"},{"id":"b","object":"model","owned_by":"organization_owner"}]}`)
	router := []byte(`{"object":"list","data":[{"id":"totally-different","object":"model","owned_by":"organization_owner"}]}`)

	rep, err := fakelmstudio.CompareKeys(fixture, router, fakelmstudio.Options{})
	if err != nil {
		t.Fatalf("compare: %v", err)
	}
	if !rep.OK() {
		t.Errorf("same shape should compare equal: %s", rep)
	}
}

func TestCompareKeysNamesTheOffendingField(t *testing.T) {
	fixture := []byte(`{"object":"list","data":[{"id":"a","object":"model","owned_by":"organization_owner"}]}`)
	regressed := []byte(`{"object":"list","data":[{"id":"a","object":"model","owned_by":"olla","available_on":["node-1"]}]}`)

	rep, err := fakelmstudio.CompareKeys(fixture, regressed, fakelmstudio.Options{})
	if err != nil {
		t.Fatalf("compare: %v", err)
	}
	if rep.OK() {
		t.Fatal("expected the added key to be caught")
	}
	if !slices.Contains(rep.Fields(), "data[].available_on") {
		t.Errorf("fields = %v, want to name data[].available_on", rep.Fields())
	}
}

// An empty non-nil allowlist means "compare everything", which the fidelity
// standard needs so a reviewer can check what the allowlist is hiding.
func TestEmptyAllowlistComparesVolatileFields(t *testing.T) {
	a := []byte(`{"id":"chatcmpl-aaa"}`)
	b := []byte(`{"id":"chatcmpl-bbb"}`)

	rep, err := fakelmstudio.CompareValues(a, b, fakelmstudio.Options{VolatileFields: []string{}})
	if err != nil {
		t.Fatalf("compare: %v", err)
	}
	if rep.OK() {
		t.Error("with an empty allowlist, id should be compared and differ")
	}
}

func TestCompareSSEStreamsDetectsMissingDone(t *testing.T) {
	complete := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	truncated := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"

	rep := fakelmstudio.CompareSSEStreams(complete, truncated, fakelmstudio.Options{})
	if rep.OK() {
		t.Error("a stream missing data: [DONE] must not compare equal ")
	}
}
