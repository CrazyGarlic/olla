package discovery

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/thushan/olla/internal/adapter/proxy/slots"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/logger"
)

// newSlotTestService builds a discovery service wired to tbl with a logger that
// captures everything, so tests can assert the once-per-warning behaviour.
func newSlotTestService(t *testing.T, tbl *slots.Table) (*ModelDiscoveryService, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	slogLogger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	log := logger.NewPlainStyledLogger(slogLogger)
	svc := NewModelDiscoveryService(nil, nil, nil, DiscoveryConfig{}, log)
	svc.SetSlotTable(tbl)
	return svc, &buf
}

func lmStudioEndpoint(url string) *domain.Endpoint {
	return &domain.Endpoint{URLString: url, Type: domain.ProfileLmStudio}
}

func slotCapacity(slots []slots.SlotInfo, model string) int {
	for _, s := range slots {
		if s.Model == model {
			return s.Capacity
		}
	}
	return -1
}

// T8: /api/v1/models returning 404 means LM Studio is older than 0.4; the box
// carries no limits (dropped from the table).
func TestT8_APIV1Models404DropsLimits(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/models" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	tbl := slots.New()
	svc, _ := newSlotTestService(t, tbl)
	ep := lmStudioEndpoint(srv.URL)

	tbl.SetBox(ep.URLString, map[string]int{"m": 2}) // known state before the 404

	svc.refreshLMStudioSlots(context.Background(), ep, nil)

	if _, ok := tbl.Snapshot().Endpoints[ep.URLString]; ok {
		t.Errorf("box should be unknown (no limits) after a 404, but Snapshot still lists it")
	}
}

// T13: a 500 keeps the last known slots in force so a busy box does not lose its
// limits.
func TestT13_500KeepsLastKnownSlots(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	tbl := slots.New()
	svc, _ := newSlotTestService(t, tbl)
	ep := lmStudioEndpoint(srv.URL)
	tbl.SetBox(ep.URLString, map[string]int{"m": 3})

	svc.refreshLMStudioSlots(context.Background(), ep, nil)

	es, ok := tbl.Snapshot().Endpoints[ep.URLString]
	if !ok {
		t.Fatal("box should keep last known state after a 500")
	}
	if cap := slotCapacity(es.Slots, "m"); cap != 3 {
		t.Errorf("capacity for m = %d, want 3 (last known kept)", cap)
	}
}

// T13: a timeout keeps the last known slots in force.
func TestT13_TimeoutKeepsLastKnownSlots(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond) // slower than the context timeout
		fmt.Fprint(w, `{"models":[]}`)
	}))
	defer srv.Close()

	tbl := slots.New()
	svc, _ := newSlotTestService(t, tbl)
	ep := lmStudioEndpoint(srv.URL)
	tbl.SetBox(ep.URLString, map[string]int{"m": 3})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	svc.refreshLMStudioSlots(ctx, ep, nil)

	es, ok := tbl.Snapshot().Endpoints[ep.URLString]
	if !ok {
		t.Fatal("box should keep last known state after a timeout")
	}
	if cap := slotCapacity(es.Slots, "m"); cap != 3 {
		t.Errorf("capacity for m = %d, want 3 (last known kept after timeout)", cap)
	}
}

// T14: a loaded model whose /api/v1/models name is not among the discovered
// /v1/models names is flagged as unmatched and warned once; the box still gets
// its slots.
func TestT14_UnmatchedLoadedNameFlagged(t *testing.T) {
	loadedKey := "qwen3-30b-a3b-abliterated-erotic-i1"
	body := fmt.Sprintf(`{"models":[{"key":%q,"loaded_instances":[{"id":%q,"config":{"parallel":4}}]}]}`, loadedKey, loadedKey)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, body)
	}))
	defer srv.Close()

	tbl := slots.New()
	svc, buf := newSlotTestService(t, tbl)
	ep := lmStudioEndpoint(srv.URL)

	// Discovered /v1/models names do not include the loaded key (name mismatch).
	discovered := []*domain.ModelInfo{{Name: "some-other-model"}}

	svc.refreshLMStudioSlots(context.Background(), ep, discovered)

	es, ok := tbl.Snapshot().Endpoints[ep.URLString]
	if !ok {
		t.Fatal("box should have slots recorded")
	}
	if cap := slotCapacity(es.Slots, loadedKey); cap != 4 {
		t.Errorf("capacity for %q = %d, want 4", loadedKey, cap)
	}

	found := false
	for _, name := range es.Unmatched {
		if name == loadedKey {
			found = true
		}
	}
	if !found {
		t.Errorf("unmatched = %v, want %q listed", es.Unmatched, loadedKey)
	}

	// A second read must not warn again for the same name.
	svc.refreshLMStudioSlots(context.Background(), ep, discovered)
	if n := strings.Count(buf.String(), loadedKey); n != 1 {
		t.Errorf("unmatched warning emitted %d times, want exactly 1", n)
	}
}
