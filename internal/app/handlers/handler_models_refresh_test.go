package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/thushan/olla/internal/adapter/discovery"
)

type refreshingDiscovery struct {
	mockDiscoveryService
	results []discovery.EndpointRefresh
	err     error
}

func (d *refreshingDiscovery) RefreshNow(context.Context) ([]discovery.EndpointRefresh, error) {
	return d.results, d.err
}

func TestModelsRefreshHandler(t *testing.T) {
	ok := &refreshingDiscovery{results: []discovery.EndpointRefresh{
		{Name: "a", OK: true}, {Name: "b", Error: "connection refused"},
	}}
	cases := []struct {
		name   string
		method string
		ds     *refreshingDiscovery
		noDS   bool
		status int
	}{
		{"post", http.MethodPost, ok, false, http.StatusOK},
		{"get", http.MethodGet, ok, false, http.StatusMethodNotAllowed},
		{"no discovery", http.MethodPost, nil, true, http.StatusServiceUnavailable},
		{"error", http.MethodPost, &refreshingDiscovery{err: errors.New("boom")}, false, http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			app := &Application{logger: newQuietLogger()}
			if !tc.noDS {
				app.discoveryService = tc.ds
			}
			rec := httptest.NewRecorder()
			app.modelsRefreshHandler(rec, httptest.NewRequest(tc.method, ModelsRefreshPath, nil))
			if rec.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", rec.Code, tc.status, rec.Body)
			}
			if tc.status != http.StatusOK {
				return
			}
			var body struct {
				Endpoints []struct {
					Name  string `json:"name"`
					Error string `json:"error"`
					OK    bool   `json:"ok"`
				} `json:"endpoints"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if len(body.Endpoints) != 2 || !body.Endpoints[0].OK || body.Endpoints[1].OK || body.Endpoints[1].Error != "connection refused" {
				t.Fatalf("body: %s", rec.Body)
			}
		})
	}
}
