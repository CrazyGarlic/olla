package discovery

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thushan/olla/internal/adapter/proxy/slots"
	"github.com/thushan/olla/internal/adapter/registry"
	"github.com/thushan/olla/internal/adapter/registry/profile"
	"github.com/thushan/olla/internal/config"
	"github.com/thushan/olla/internal/logger"
)

// fakeBox is an LM Studio box whose model list tests can change.
type fakeBox struct {
	srv        *httptest.Server
	mu         sync.Mutex
	models     []string
	loaded     map[string]int // loaded model -> parallel requests
	factsFail  bool
	modelReads atomic.Int32
	hold       chan struct{} // when set, /v1/models waits for it to close
}

func newFakeBox(t *testing.T, models ...string) *fakeBox {
	t.Helper()
	b := &fakeBox{models: models}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		models, factsFail, hold := append([]string(nil), b.models...), b.factsFail, b.hold
		loaded := map[string]int{}
		for m, n := range b.loaded {
			loaded[m] = n
		}
		b.mu.Unlock()
		switch r.URL.Path {
		case "/v1/models":
			b.modelReads.Add(1)
			if hold != nil {
				<-hold
			}
			var data []string
			for _, m := range models {
				data = append(data, fmt.Sprintf(`{"id":%q,"object":"model","owned_by":"organization_owner"}`, m))
			}
			fmt.Fprintf(w, `{"object":"list","data":[%s]}`, strings.Join(data, ","))
		case "/api/v1/models":
			if factsFail {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			var data []string
			for _, m := range models {
				instances := ""
				if n, ok := loaded[m]; ok {
					instances = fmt.Sprintf(`{"id":%q,"config":{"parallel":%d}}`, m, n)
				}
				data = append(data, fmt.Sprintf(`{"type":"llm","key":%q,"display_name":%q,"capabilities":{"vision":true,"trained_for_tool_use":false,"reasoning":{"allowed_options":["on"]}},"loaded_instances":[%s]}`, m, "Name "+m, instances))
			}
			fmt.Fprintf(w, `{"models":[%s]}`, strings.Join(data, ","))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *fakeBox) set(models ...string) {
	b.mu.Lock()
	b.models = models
	b.mu.Unlock()
}

type refreshFixture struct {
	svc  *ModelDiscoveryService
	reg  *registry.UnifiedMemoryModelRegistry
	tbl  *slots.Table
	urls map[string]string // box name -> URL
}

func newRefreshFixture(t *testing.T, boxes map[string]string) *refreshFixture {
	t.Helper()
	log := logger.NewPlainStyledLogger(slog.New(slog.NewTextHandler(&strings.Builder{}, nil)))

	repo := NewStaticEndpointRepository()
	var cfgs []config.EndpointConfig
	for name, url := range boxes {
		cfgs = append(cfgs, config.EndpointConfig{
			Name: name, URL: url, Type: "lm-studio", ModelURL: "/v1/models", HealthCheckURL: "/v1/models",
			CheckInterval: 5 * time.Second, CheckTimeout: 2 * time.Second,
		})
	}
	if err := repo.LoadFromConfig(context.Background(), cfgs); err != nil {
		t.Fatal(err)
	}

	factory, err := profile.NewFactoryWithDefaults()
	if err != nil {
		t.Fatal(err)
	}
	client := NewHTTPModelDiscoveryClient(factory, log, &http.Client{Timeout: 5 * time.Second})
	reg := registry.NewUnifiedMemoryModelRegistry(log, nil, nil, nil)
	svc := NewModelDiscoveryService(client, repo, reg, DiscoveryConfig{Timeout: 5 * time.Second, ConcurrentWorkers: 2}, log)
	tbl := slots.New()
	svc.SetSlotTable(tbl)
	return &refreshFixture{svc: svc, reg: reg, tbl: tbl, urls: boxes}
}

// listed returns the combined model list as "id@box,box" entries, sorted.
func (f *refreshFixture) listed(t *testing.T) []string {
	t.Helper()
	names := map[string]string{}
	for name, url := range f.urls {
		names[url] = name
	}
	models, err := f.reg.GetUnifiedModels(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, m := range models {
		var boxes []string
		for _, se := range m.SourceEndpoints {
			boxes = append(boxes, names[se.EndpointURL])
		}
		sort.Strings(boxes)
		native := m.SourceEndpoints[0].NativeName
		out = append(out, native+"@"+strings.Join(boxes, ","))
	}
	sort.Strings(out)
	return out
}

func mustRefresh(t *testing.T, svc *ModelDiscoveryService) map[string]EndpointRefresh {
	t.Helper()
	res, err := svc.RefreshNow(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]EndpointRefresh{}
	for _, r := range res {
		out[r.Name] = r
	}
	return out
}

func TestRefreshNow_AddsAndRemovesModels(t *testing.T) {
	a, b := newFakeBox(t, "alpha", "shared"), newFakeBox(t, "shared")
	f := newRefreshFixture(t, map[string]string{"a": a.srv.URL, "b": b.srv.URL})

	mustRefresh(t, f.svc)
	if got, want := strings.Join(f.listed(t), " "), "alpha@a shared@a,b"; got != want {
		t.Fatalf("first refresh: got %q, want %q", got, want)
	}

	// alpha deleted, beta downloaded on a; shared deleted from a only.
	a.set("beta")
	res := mustRefresh(t, f.svc)
	if !res["a"].OK || !res["b"].OK {
		t.Fatalf("results: %+v", res)
	}
	if got, want := strings.Join(f.listed(t), " "), "beta@a shared@b"; got != want {
		t.Fatalf("after change: got %q, want %q", got, want)
	}

	// shared deleted everywhere.
	b.set()
	mustRefresh(t, f.svc)
	if got, want := strings.Join(f.listed(t), " "), "beta@a"; got != want {
		t.Fatalf("after delete: got %q, want %q", got, want)
	}
}

func TestRefreshNow_OneBoxDownOtherStillRescanned(t *testing.T) {
	a, down := newFakeBox(t, "alpha"), newFakeBox(t, "gone")
	f := newRefreshFixture(t, map[string]string{"a": a.srv.URL, "down": down.srv.URL})
	mustRefresh(t, f.svc)

	down.srv.Close()
	a.set("alpha", "beta")
	res := mustRefresh(t, f.svc)
	if !res["a"].OK {
		t.Fatalf("a: %+v", res["a"])
	}
	if res["down"].OK || res["down"].Error == "" {
		t.Fatalf("down should fail with a reason: %+v", res["down"])
	}
	if got, want := strings.Join(f.listed(t), " "), "alpha@a beta@a gone@down"; got != want {
		t.Fatalf("got %q, want %q (failed box keeps its last good scan)", got, want)
	}
}

func TestRefreshNow_FactsReported(t *testing.T) {
	a := newFakeBox(t, "alpha")
	f := newRefreshFixture(t, map[string]string{"a": a.srv.URL})
	mustRefresh(t, f.svc)

	facts := f.tbl.Facts(a.srv.URL)
	if len(facts) != 1 || facts[0].Model != "alpha" || facts[0].DisplayName != "Name alpha" ||
		!facts[0].Vision || facts[0].ToolUse || !facts[0].Reasoning {
		t.Fatalf("facts: %+v", facts)
	}
}

func TestRefreshNow_FailedFactsReadFailsTheBox(t *testing.T) {
	a := newFakeBox(t, "alpha")
	f := newRefreshFixture(t, map[string]string{"a": a.srv.URL})
	mustRefresh(t, f.svc)

	a.mu.Lock()
	a.factsFail = true
	a.mu.Unlock()
	res := mustRefresh(t, f.svc)
	if res["a"].OK || !strings.HasPrefix(res["a"].Error, "model facts: ") {
		t.Fatalf("a: %+v", res["a"])
	}
	if facts := f.tbl.Facts(a.srv.URL); facts != nil {
		t.Fatalf("stale facts kept: %+v", facts)
	}
}

// A caller that arrives while a pass runs gets a later pass, shared with the
// other callers that waited with it.
func TestRefreshNow_CallerMidPassGetsLaterSharedPass(t *testing.T) {
	a := newFakeBox(t, "alpha")
	f := newRefreshFixture(t, map[string]string{"a": a.srv.URL})

	hold := make(chan struct{})
	a.mu.Lock()
	a.hold = hold
	a.mu.Unlock()

	first := make(chan struct{})
	go func() { mustRefresh(t, f.svc); close(first) }()
	for a.modelReads.Load() == 0 {
		time.Sleep(time.Millisecond)
	}

	// Change the box mid-pass, then two callers ask.
	a.set("alpha", "beta")
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); mustRefresh(t, f.svc) }()
	}
	time.Sleep(50 * time.Millisecond)
	a.mu.Lock()
	a.hold = nil
	a.mu.Unlock()
	close(hold)
	<-first
	wg.Wait()

	if got := a.modelReads.Load(); got != 2 {
		t.Fatalf("model reads = %d, want 2 (one pass, then one shared later pass)", got)
	}
	if got, want := strings.Join(f.listed(t), " "), "alpha@a beta@a"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestDiscoverEndpoint_WaitsForRunningPass(t *testing.T) {
	a := newFakeBox(t, "alpha")
	f := newRefreshFixture(t, map[string]string{"a": a.srv.URL})
	endpoints, _ := f.svc.endpointRepo.GetAll(context.Background())

	if err := f.svc.lockPass(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := f.svc.DiscoverEndpoint(ctx, endpoints[0]); err == nil {
		t.Fatal("DiscoverEndpoint ran while a pass held the lock")
	}
	f.svc.unlockPass()
	if err := f.svc.DiscoverEndpoint(context.Background(), endpoints[0]); err != nil {
		t.Fatal(err)
	}
}
