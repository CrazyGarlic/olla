package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thushan/olla/internal/adapter/balancer"
	"github.com/thushan/olla/internal/adapter/inspector"
	"github.com/thushan/olla/internal/adapter/proxy"
	"github.com/thushan/olla/internal/adapter/proxy/slots"
	"github.com/thushan/olla/internal/adapter/registry"
	"github.com/thushan/olla/internal/adapter/registry/profile"
	"github.com/thushan/olla/internal/config"
	"github.com/thushan/olla/internal/core/constants"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/test/fakelmstudio"
)

const (
	buildA = "Qwen4-35B-Unbound"
	buildB = "qwen4-35b-a3b-unbound"
	family = "qwen4-35b"
)

// familyStack is a provider-route Application over fake LM Studio boxes, using the
// real inspector chain, model registry, sticky wrapper, slot table and Olla engine,
// so a test drives POST /olla/openai/v1/chat/completions the way an upstream caller does.
type familyStack struct {
	app       *Application
	slots     *slots.Table
	sticky    *balancer.StickySessionWrapper
	stickyCfg config.StickySessionConfig
	endpoints []*domain.Endpoint
	nodes     []*fakelmstudio.Node
}

// newFamilyStack starts one fake box per model list. slotLimit > 0 gives every
// box that many slots for each of its models and enables slot-aware dispatch.
func newFamilyStack(t *testing.T, slotLimit int, holds []chan struct{}, boxModels ...string) *familyStack {
	t.Helper()
	log := &mockStyledLogger{}

	stickyCfg := config.StickySessionConfig{
		Enabled:         true,
		KeySources:      []string{"session_header", "prefix_hash"},
		MaxSessions:     100,
		IdleTTLSeconds:  60,
		PrefixHashBytes: 512,
	}

	reg := registry.NewUnifiedMemoryModelRegistry(log, nil, nil, nil)
	table := slots.New()
	var nodes []*fakelmstudio.Node
	var endpoints []*domain.Endpoint

	for i, m := range boxModels {
		cfg := fakelmstudio.Config{Name: "box-" + string(rune('a'+i)), Models: []string{m}}
		if slotLimit > 0 {
			cfg.Slots = map[string]int{m: slotLimit}
		}
		if holds != nil {
			cfg.HoldChat = holds[i]
		}
		node := fakelmstudio.New(t, cfg)
		nodes = append(nodes, node)

		u, err := url.Parse(node.URL())
		require.NoError(t, err)
		ep := &domain.Endpoint{Name: node.Name(), URL: u, URLString: node.URL(), Status: domain.StatusHealthy, Type: "lm-studio"}
		endpoints = append(endpoints, ep)

		reg.RegisterEndpoint(ep)
		require.NoError(t, reg.RegisterModelsWithEndpoint(context.Background(), ep,
			[]*domain.ModelInfo{{Name: m, LastSeen: time.Now()}}))
		if slotLimit > 0 {
			table.SetBox(node.URL(), map[string]int{m: slotLimit})
		}
	}
	require.Eventually(t, func() bool {
		got, err := reg.GetUnifiedModels(context.Background())
		return err == nil && len(got) >= 1
	}, 2*time.Second, 20*time.Millisecond, "models never finished unifying")

	discovery := &mockDiscoveryServiceWithHealthy{endpoints: endpoints}
	stats := &mockStatsCollector{}

	inner, err := balancer.NewFactory(stats).Create("round-robin")
	require.NoError(t, err)
	sticky := balancer.NewStickySessionWrapper(inner, stickyCfg)
	sticky.Start()
	t.Cleanup(sticky.Stop)

	proxyCfg := &proxy.Configuration{
		ProxyPrefix:         "/olla",
		ConnectionTimeout:   5 * time.Second,
		ConnectionKeepAlive: 30 * time.Second,
		ResponseTimeout:     30 * time.Second,
		StreamBufferSize:    8192,
	}
	svc, err := proxy.NewFactory(stats, nil, log).Create(proxy.DefaultProxyOlla, discovery, sticky, proxyCfg)
	require.NoError(t, err)
	if slotLimit > 0 {
		ss, ok := svc.(interface{ SetSlotTable(*slots.Table) })
		require.True(t, ok, "engine must accept a slot table")
		ss.SetSlotTable(table)
	}

	pf, err := profile.NewFactory("../../../config/profiles")
	require.NoError(t, err)
	insp := inspector.NewFactory(pf, log)
	chain := insp.CreateChain()
	chain.AddInspector(insp.CreatePathInspector())
	body, err := insp.CreateBodyInspector()
	require.NoError(t, err)
	chain.AddInspector(body)

	cfg := &config.Config{}
	cfg.Proxy.StickySessions = stickyCfg

	app := &Application{
		Config:           cfg,
		logger:           log,
		proxyService:     svc,
		discoveryService: discovery,
		inspectorChain:   chain,
		profileFactory:   pf,
		modelRegistry:    reg,
		aliasResolver:    registry.NewAliasResolver(nil, log),
		statsCollector:   stats,
		repository:       &mockEndpointRepository{},
		StartTime:        time.Now(),
	}
	return &familyStack{app: app, slots: table, sticky: sticky, stickyCfg: stickyCfg, endpoints: endpoints, nodes: nodes}
}

// chat sends one chat completion through the provider-prefix route.
func (s *familyStack) chat(model, session string) *httptest.ResponseRecorder {
	body := `{"model":"` + model + `","messages":[{"role":"system","content":"same system prompt"},{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/olla/openai/v1/chat/completions", strings.NewReader(body))
	req.Header.Set(constants.HeaderContentType, constants.ContentTypeJSON)
	if session != "" {
		req.Header.Set(constants.HeaderXOllaSessionID, session)
	}
	w := httptest.NewRecorder()
	s.app.providerProxyHandler(w, req)
	return w
}

// served reports which box handled a response, by its X-Olla-Endpoint header.
func served(w *httptest.ResponseRecorder) string {
	return w.Header().Get(constants.HeaderXOllaEndpoint)
}

func TestFamilyRoute_RewritesModelPerBoxAndKeepsChatOnOneBox(t *testing.T) {
	s := newFamilyStack(t, 0, nil, buildA, buildB)

	first := s.chat(family, "chat-1")
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())
	box := served(first)
	require.NotEmpty(t, box)
	assert.Equal(t, "miss", first.Header().Get(constants.HeaderXOllaStickySession))

	// every later message of the chat stays on that box, and the box always
	// receives its own build name (a box rejects a name it does not serve)
	for range 3 {
		w := s.chat(family, "chat-1")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, box, served(w))
		assert.Equal(t, "hit", w.Header().Get(constants.HeaderXOllaStickySession))
	}

	// other chats spread over both boxes, each receiving its own build name
	seen := map[string]bool{}
	for _, id := range []string{"chat-2", "chat-3", "chat-4", "chat-5"} {
		w := s.chat(family, id)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		seen[served(w)] = true
	}
	assert.Len(t, seen, 2, "new chats should use both boxes")

	for _, n := range s.nodes {
		for _, r := range n.Requests() {
			if r.Path != "/v1/chat/completions" {
				continue
			}
			want := buildA
			if n.Name() == "box-b" {
				want = buildB
			}
			assert.Equal(t, want, r.Model, "box %s received the wrong model name", n.Name())
		}
	}
}

func TestFamilyRoute_ExactServedNameRoutesExactly(t *testing.T) {
	s := newFamilyStack(t, 0, nil, buildA, buildB)

	for _, id := range []string{"c1", "c2", "c3"} {
		w := s.chat(buildB, id)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, "box-b", served(w))
		w = s.chat(buildA, id)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, "box-a", served(w))
	}
}

func TestFamilyRoute_StickyKeyUsesRequestedFamilyName(t *testing.T) {
	s := newFamilyStack(t, 0, nil, buildA, buildB)
	capture := &captureProxyService{}
	s.app.proxyService = capture

	w := s.chat(family, "chat-key")
	require.Equal(t, http.StatusOK, w.Code)
	require.NotNil(t, capture.capturedCtx)

	key, _ := capture.capturedCtx.Value(constants.ContextStickyKeyKey).(string)
	assert.True(t, strings.HasSuffix(key, ":"+family),
		"the sticky key must be scoped to the requested family name, got %q", key)

	aliasMap, _ := capture.capturedCtx.Value(constants.ContextModelAliasMapKey).(map[string]string)
	assert.Len(t, aliasMap, 2, "the per-box rewrite map must reach the proxy context")
	assert.ElementsMatch(t, []string{buildA, buildB}, []string{aliasMap[s.nodes[0].URL()], aliasMap[s.nodes[1].URL()]})
}

func TestFamilyRoute_BusyPinnedBoxIsWaitedFor(t *testing.T) {
	holds := []chan struct{}{make(chan struct{}), make(chan struct{})}
	s := newFamilyStack(t, 1, holds, buildA, buildB)

	// the first message of a chat has no pin and takes a free box
	type result struct{ w *httptest.ResponseRecorder }
	firstDone := make(chan result, 1)
	go func() { firstDone <- result{s.chat(family, "chat-1")} }()

	var pinned, other *fakelmstudio.Node
	require.Eventually(t, func() bool {
		for i, n := range s.nodes {
			if n.ChatRequestCount() == 1 {
				pinned, other = n, s.nodes[1-i]
				return true
			}
		}
		return false
	}, 3*time.Second, 5*time.Millisecond, "first message never reached a box")
	pinnedHold := holds[0]
	if pinned == s.nodes[1] {
		pinnedHold = holds[1]
	}

	// the pinned box is at its slot limit; the next message of the same chat
	// waits for it even though the other box is free
	secondDone := make(chan result, 1)
	go func() { secondDone <- result{s.chat(family, "chat-1")} }()

	require.Eventually(t, func() bool {
		n := 0
		for _, c := range s.slots.Snapshot().Waiting {
			n += c
		}
		return n == 1
	}, 3*time.Second, 5*time.Millisecond, "second message should be waiting for the pinned box")
	assert.Zero(t, other.ChatRequestCount(), "the chat must not move to the free box")

	// a different chat has no pin and goes to the free box straight away
	holdOther := holds[0]
	if other == s.nodes[1] {
		holdOther = holds[1]
	}
	close(holdOther)
	w := s.chat(family, "chat-2")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, other.Name(), served(w))

	close(pinnedHold)
	for _, ch := range []chan result{firstDone, secondDone} {
		select {
		case r := <-ch:
			require.Equal(t, http.StatusOK, r.w.Code, r.w.Body.String())
			assert.Equal(t, pinned.Name(), served(r.w))
		case <-time.After(5 * time.Second):
			t.Fatal("a message to the pinned box never finished")
		}
	}
	assert.Equal(t, 2, pinned.ChatRequestCount())
}

// pin records that a chat lives on one box, as an earlier message would have. It is
// done directly so the box has never been dialled: a closed box with a pooled
// keep-alive connection fails differently from one that is simply switched off.
func (s *familyStack) pin(t *testing.T, model, session string, box int) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/olla/openai/v1/chat/completions", nil)
	req.Header.Set(constants.HeaderXOllaSessionID, session)
	key, source := balancer.ComputeStickyKey(req, model, s.stickyCfg, nil)
	require.NotEmpty(t, key)

	ctx := context.WithValue(context.Background(), constants.ContextStickyKeyKey, key)
	ctx = context.WithValue(ctx, constants.ContextStickyKeySourceKey, source)
	_, err := s.sticky.Select(ctx, []*domain.Endpoint{s.endpoints[box]})
	require.NoError(t, err)
}

func TestFamilyRoute_UnreachablePinnedBoxIsRepinned(t *testing.T) {
	s := newFamilyStack(t, 1, nil, buildA, buildB)
	s.pin(t, family, "chat-1", 0)
	s.nodes[0].Stop()

	moved := s.chat(family, "chat-1")
	require.Equal(t, http.StatusOK, moved.Code, moved.Body.String())
	assert.Equal(t, "box-b", served(moved))
	assert.Equal(t, "repin", moved.Header().Get(constants.HeaderXOllaStickySession))

	// the chat now lives on the other box
	again := s.chat(family, "chat-1")
	require.Equal(t, http.StatusOK, again.Code, again.Body.String())
	assert.Equal(t, "box-b", served(again))
	assert.Equal(t, "hit", again.Header().Get(constants.HeaderXOllaStickySession))
}
