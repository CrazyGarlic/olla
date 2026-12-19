// Package fakelmstudio replays recorded LM Studio responses from an in-process
// HTTP server, so conformance and resilience suites need no real node, no
// GPU and no non-loopback network access.
//
// A node owns its loopback address for its whole lifetime. Stop() closes the
// listener but keeps the address, and Start() rebinds it. That is what lets a
// single node model "powered off, then back on" without the test having to
// rewrite the router's configuration mid-run.
package fakelmstudio

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// Mode selects the failure behaviour a node exhibits on chat completions.
// Model listing stays honest in every mode except ModeConnectionRefused, since
// a node that answers /v1/models but then misbehaves on inference is the
// interesting case for resilience tests.
type Mode int

const (
	// ModeNormal replays the recorded fixtures faithfully.
	ModeNormal Mode = iota

	// ModeAcceptThenHang completes the TCP handshake, reads the request, then
	// never writes a byte. Distinct from a refused connection: the client is
	// committed and only a timeout can free it.
	ModeAcceptThenHang

	// ModeTruncatedStream emits ChunksBeforeClose SSE events and then drops the
	// connection without the terminal `data: [DONE]`.
	ModeTruncatedStream

	// ModeConnectionRefused keeps the address reserved but nothing listening,
	// reproducing a switched-off box (see fixtures README).
	ModeConnectionRefused
)

func (m Mode) String() string {
	switch m {
	case ModeNormal:
		return "normal"
	case ModeAcceptThenHang:
		return "accept-then-hang"
	case ModeTruncatedStream:
		return "truncated-stream"
	case ModeConnectionRefused:
		return "connection-refused"
	default:
		return fmt.Sprintf("mode(%d)", int(m))
	}
}

// DefaultFixtureStatus records the HTTP status observed for each fixture.
// Kept in step with the table in fixtures/lmstudio/PROVENANCE.md; both are
// UNVERIFIED until a real capture replaces the synthetic fixtures.
var DefaultFixtureStatus = map[string]int{
	"models.json":                 http.StatusOK,
	"chat_completion.json":        http.StatusOK,
	"chat_completion_stream.sse":  http.StatusOK,
	"error_unknown_model.json":    http.StatusNotFound,
	"error_model_not_loaded.json": http.StatusBadRequest,
}

// Config describes one fake node. The zero value is a usable normal node
// advertising whatever models the recorded fixture lists.
type Config struct {
	// Name appears in failure messages. Defaults to the bound address.
	Name string

	// Models overrides the advertised model ids. Nil means "use the fixture's".
	// Entries keep the fixture's per-model JSON shape, so overriding the ids
	// does not disturb byte-shape conformance.
	Models []string

	// FixtureDir defaults to test/fixtures/lmstudio resolved from this package.
	FixtureDir string

	Mode Mode

	// ChunksBeforeClose applies to ModeTruncatedStream. Zero means 3, which is
	// enough to prove the client saw real content before the drop.
	ChunksBeforeClose int

	// ChunkDelay is injected between SSE events so a test can distinguish true
	// incremental passthrough from a proxy that buffers the whole stream.
	ChunkDelay time.Duration

	// Slots maps an advertised model id to its parallel (max concurrent) value.
	// A model present here is "loaded" with that many slots on /api/v1/models; a
	// listed-but-absent model is downloaded only. Feeds slot-aware dispatch tests.
	Slots map[string]int

	// HoldChat, when set, makes /v1/chat/completions block on it before writing
	// the response, so a test can hold a box's slot open until released.
	HoldChat <-chan struct{}
}

// RecordedRequest is one request the node received.
type RecordedRequest struct {
	At     time.Time
	Method string
	Path   string
	Model  string
	Stream bool
}

// Node is a running fake LM Studio instance.
type Node struct {
	t   testing.TB
	srv *http.Server

	// fixtures are read once at construction so a test cannot be affected by
	// the files changing underneath it mid-run.
	modelsTemplate modelEntry
	fixtureModels  []string
	chatBody       []byte
	sseEvents      []string
	unknownModel   []byte
	notLoaded      []byte

	// hung tracks in-flight ModeAcceptThenHang handlers so Close can release
	// them rather than block on the server's graceful shutdown.
	hung chan struct{}

	name     string
	addr     string
	listener net.Listener

	models   []string
	requests []RecordedRequest

	mode              Mode
	chunksBeforeClose int
	chunkDelay        time.Duration

	holdCh <-chan struct{} // when non-nil, chat requests block on it before responding
	slots  map[string]int  // advertised model id -> parallel, for /api/v1/models

	mu      sync.Mutex
	running bool
	closed  bool
}

type modelEntry struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	OwnedBy string `json:"owned_by"`
}

type modelsResponse struct {
	Data   []modelEntry `json:"data"`
	Object string       `json:"object"`
}

// LM Studio's /api/v1/models lists each loaded instance under loaded_instances
// with its config.parallel, and every downloaded-only model with an empty list.
type lmStudioV1Model struct {
	Type            string             `json:"type"`
	Key             string             `json:"key"`
	LoadedInstances []lmStudioInstance `json:"loaded_instances"`
}

type lmStudioInstance struct {
	ID     string `json:"id"`
	Config struct {
		Parallel int `json:"parallel"`
	} `json:"config"`
}

type lmStudioV1ModelsResponse struct {
	Models []lmStudioV1Model `json:"models"`
}

// New starts a fake node and registers cleanup with t.
func New(t testing.TB, cfg Config) *Node {
	t.Helper()

	dir := cfg.FixtureDir
	if dir == "" {
		dir = FixtureDir()
	}

	n := &Node{
		t:                 t,
		name:              cfg.Name,
		mode:              cfg.Mode,
		chunksBeforeClose: cfg.ChunksBeforeClose,
		chunkDelay:        cfg.ChunkDelay,
		hung:              make(chan struct{}),
	}
	if n.chunksBeforeClose == 0 {
		n.chunksBeforeClose = 3
	}

	n.holdCh = cfg.HoldChat
	n.slots = cfg.Slots

	n.loadFixtures(dir)

	n.models = cfg.Models
	if n.models == nil {
		n.models = append([]string(nil), n.fixtureModels...)
	}

	// Bind first so the address exists even for a node that will never serve;
	// ModeConnectionRefused needs a reserved-then-abandoned address.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fakelmstudio: listen: %v", err)
	}
	n.addr = ln.Addr().String()
	if n.name == "" {
		n.name = n.addr
	}

	if cfg.Mode == ModeConnectionRefused {
		_ = ln.Close()
	} else {
		n.serveOn(ln)
	}

	t.Cleanup(n.Close)
	return n
}

// FixtureDir resolves test/fixtures/lmstudio from this source file, so callers
// in any package get the same fixtures regardless of their working directory.
func FixtureDir() string {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		return filepath.Join("test", "fixtures", "lmstudio")
	}
	return filepath.Join(filepath.Dir(thisFile), "..", "fixtures", "lmstudio")
}

func (n *Node) loadFixtures(dir string) {
	n.t.Helper()

	read := func(name string) []byte {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			n.t.Fatalf("fakelmstudio: read fixture %s: %v", name, err)
		}
		return b
	}

	var mr modelsResponse
	if err := json.Unmarshal(read("models.json"), &mr); err != nil {
		n.t.Fatalf("fakelmstudio: parse models.json: %v", err)
	}
	if len(mr.Data) == 0 {
		n.t.Fatal("fakelmstudio: models.json has no entries to use as a shape template")
	}
	n.modelsTemplate = mr.Data[0]
	for _, m := range mr.Data {
		n.fixtureModels = append(n.fixtureModels, m.ID)
	}

	n.chatBody = read("chat_completion.json")
	n.unknownModel = read("error_unknown_model.json")
	n.notLoaded = read("error_model_not_loaded.json")
	n.sseEvents = parseSSE(string(read("chat_completion_stream.sse")))
	if len(n.sseEvents) == 0 {
		n.t.Fatal("fakelmstudio: chat_completion_stream.sse yielded no events")
	}
}

// parseSSE splits a recorded transcript into events, keeping each event's own
// bytes intact so replay reproduces the original framing.
func parseSSE(raw string) []string {
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	out := make([]string, 0, 16)
	for _, ev := range strings.Split(raw, "\n\n") {
		if strings.TrimSpace(ev) != "" {
			out = append(out, ev)
		}
	}
	return out
}

func (n *Node) serveOn(ln net.Listener) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/models", n.handleAPIV1Models)
	mux.HandleFunc("/v1/models", n.handleModels)
	mux.HandleFunc("/v1/chat/completions", n.handleChat)
	mux.HandleFunc("/", n.handleNotFound)

	n.mu.Lock()
	n.listener = ln
	n.srv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	n.running = true
	srv := n.srv
	n.mu.Unlock()

	go func() { _ = srv.Serve(ln) }()
}

// URL is the node's base address. It is stable across Stop/Start.
func (n *Node) URL() string { return "http://" + n.addr }

// Name identifies the node in assertion failures.
func (n *Node) Name() string { return n.name }

// SetModels changes what the node advertises, for dynamic-discovery tests.
func (n *Node) SetModels(models []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.models = append([]string(nil), models...)
}

// Models returns what the node currently advertises.
func (n *Node) Models() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]string(nil), n.models...)
}

// SetMode switches failure behaviour on a running node.
func (n *Node) SetMode(m Mode) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.mode = m
}

// SetChunkDelay adjusts the injected inter-chunk delay on a running node.
func (n *Node) SetChunkDelay(d time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.chunkDelay = d
}

// Requests returns every request the node has received, in order.
func (n *Node) Requests() []RecordedRequest {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]RecordedRequest(nil), n.requests...)
}

// RequestCount is the number of requests received, including model listings.
func (n *Node) RequestCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.requests)
}

// ChatRequestCount counts only chat completions, which is what routing
// assertions care about; health checks poll /v1/models and would otherwise
// swamp the count.
func (n *Node) ChatRequestCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	count := 0
	for _, r := range n.requests {
		if r.Path == "/v1/chat/completions" {
			count++
		}
	}
	return count
}

// ResetRequests clears the recorded log, for tests that assert on a phase.
func (n *Node) ResetRequests() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.requests = nil
}

// Stop takes the node off the network while keeping its address reserved, so
// subsequent dials are refused exactly as they would be against a box that has
// been switched off.
func (n *Node) Stop() {
	n.mu.Lock()
	if !n.running || n.closed {
		n.mu.Unlock()
		return
	}
	n.running = false
	srv := n.srv
	n.srv = nil
	n.listener = nil
	n.mu.Unlock()

	_ = srv.Close()
}

// Start rebinds the node's original address.
func (n *Node) Start() {
	n.mu.Lock()
	if n.running || n.closed {
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()

	ln, err := net.Listen("tcp", n.addr)
	if err != nil {
		n.t.Fatalf("fakelmstudio: %s could not rebind %s: %v", n.name, n.addr, err)
	}
	n.serveOn(ln)
}

// Close shuts the node down permanently and releases any hung handlers.
func (n *Node) Close() {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	n.closed = true
	n.running = false
	srv := n.srv
	n.srv = nil
	close(n.hung)
	n.mu.Unlock()

	if srv != nil {
		_ = srv.Close()
	}
}

func (n *Node) record(r RecordedRequest) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.requests = append(n.requests, r)
}

func (n *Node) snapshot() (Mode, []string, time.Duration, int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.mode, append([]string(nil), n.models...), n.chunkDelay, n.chunksBeforeClose
}
