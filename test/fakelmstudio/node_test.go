package fakelmstudio_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thushan/olla/test/fakelmstudio"
)

const chatBody = `{"model":"qwen2.5-7b-instruct","messages":[{"role":"user","content":"hi"}]}`

func post(t *testing.T, url, body string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post %s: %v", url, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp, b
}

func get(t *testing.T, url string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("get %s: %v", url, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp, b
}

// TestReplayMatchesFixture proves the harness is a faithful stand-in for the
// recorded node, which is the premise every downstream suite rests on.
func TestReplayMatchesFixture(t *testing.T) {
	node := fakelmstudio.New(t, fakelmstudio.Config{Name: "node-1"})

	t.Run("models", func(t *testing.T) {
		want, err := fakelmstudio.LoadFixture("models.json")
		if err != nil {
			t.Fatalf("load fixture: %v", err)
		}

		resp, got := get(t, node.URL()+"/v1/models")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}

		rep, err := fakelmstudio.CompareValues(want, got, fakelmstudio.Options{})
		if err != nil {
			t.Fatalf("compare: %v", err)
		}
		if !rep.OK() {
			t.Errorf("replayed /v1/models differs from fixture: %s", rep)
		}
	})

	t.Run("non_streaming_completion", func(t *testing.T) {
		want, err := fakelmstudio.LoadFixture("chat_completion.json")
		if err != nil {
			t.Fatalf("load fixture: %v", err)
		}

		resp, got := post(t, node.URL()+"/v1/chat/completions", chatBody)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}

		rep, err := fakelmstudio.CompareValues(want, got, fakelmstudio.Options{})
		if err != nil {
			t.Fatalf("compare: %v", err)
		}
		if !rep.OK() {
			t.Errorf("replayed completion differs from fixture: %s", rep)
		}
	})

	t.Run("streaming_completion", func(t *testing.T) {
		want, err := fakelmstudio.LoadFixture("chat_completion_stream.sse")
		if err != nil {
			t.Fatalf("load fixture: %v", err)
		}

		resp, got := post(t, node.URL()+"/v1/chat/completions",
			`{"model":"qwen2.5-7b-instruct","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
		if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
			t.Errorf("content-type = %q, want text/event-stream", ct)
		}

		rep := fakelmstudio.CompareSSEStreams(string(want), string(got), fakelmstudio.Options{})
		if !rep.OK() {
			t.Errorf("replayed stream differs from fixture: %s", rep)
		}

		events := fakelmstudio.ParseSSEStream(string(got))
		if len(events) == 0 || !events[len(events)-1].Done {
			t.Error("stream did not terminate with data: [DONE] ")
		}
	})
}

// TestUnknownModelServesErrorFixture checks the node serves the unknown-model
// error fixture.
func TestUnknownModelServesErrorFixture(t *testing.T) {
	node := fakelmstudio.New(t, fakelmstudio.Config{Models: []string{"only-this-one"}})

	resp, got := post(t, node.URL()+"/v1/chat/completions",
		`{"model":"model-that-does-not-exist","messages":[]}`)

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}

	want, err := fakelmstudio.LoadFixture("error_unknown_model.json")
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}
	rep, err := fakelmstudio.CompareValues(want, got, fakelmstudio.Options{})
	if err != nil {
		t.Fatalf("compare: %v", err)
	}
	if !rep.OK() {
		t.Errorf("error body differs from fixture: %s", rep)
	}
}

// TestConcurrentMultiInstance proves an arbitrary number of nodes coexist on
// ephemeral ports and stay independently addressable under concurrent load.
func TestConcurrentMultiInstance(t *testing.T) {
	const nodeCount = 5
	const callsPerNode = 10

	configs := make([]fakelmstudio.Config, 0, nodeCount)
	for i := range nodeCount {
		configs = append(configs, fakelmstudio.Config{
			Name:   fmt.Sprintf("node-%d", i),
			Models: []string{fmt.Sprintf("model-%d", i)},
		})
	}
	cluster := fakelmstudio.NewCluster(t, configs...)

	seen := make(map[string]bool, nodeCount)
	for _, u := range cluster.URLs() {
		if seen[u] {
			t.Fatalf("two nodes bound the same address %s", u)
		}
		seen[u] = true
	}

	var wg sync.WaitGroup
	for i, n := range cluster.Nodes {
		for range callsPerNode {
			wg.Add(1)
			go func(i int, url string) {
				defer wg.Done()
				req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
					url+"/v1/chat/completions",
					strings.NewReader(fmt.Sprintf(`{"model":"model-%d","messages":[]}`, i)))
				if err != nil {
					return
				}
				req.Header.Set("Content-Type", "application/json")
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}(i, n.URL())
		}
	}
	wg.Wait()

	for _, n := range cluster.Nodes {
		if got := n.ChatRequestCount(); got != callsPerNode {
			t.Errorf("%s received %d chat requests, want %d", n.Name(), got, callsPerNode)
		}
	}
}

// TestAcceptThenHang: the node completes the handshake and then never answers,
// so only the client's own deadline frees it.
func TestAcceptThenHang(t *testing.T) {
	node := fakelmstudio.New(t, fakelmstudio.Config{Mode: fakelmstudio.ModeAcceptThenHang})

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		node.URL()+"/v1/chat/completions", strings.NewReader(chatBody))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	start := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected the request to time out, but it returned a response")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want context deadline exceeded", err)
	}
	if elapsed := time.Since(start); elapsed < 250*time.Millisecond {
		t.Errorf("failed after %v, want the full client deadline; the node answered early", elapsed)
	}
	if node.ChatRequestCount() != 1 {
		t.Errorf("node recorded %d chat requests, want 1 (the request must be accepted, not refused)", node.ChatRequestCount())
	}
}

// TestTruncatedStream: K chunks then an abrupt close with no terminal [DONE].
func TestTruncatedStream(t *testing.T) {
	const k = 3
	node := fakelmstudio.New(t, fakelmstudio.Config{
		Mode:              fakelmstudio.ModeTruncatedStream,
		ChunksBeforeClose: k,
	})

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		node.URL()+"/v1/chat/completions",
		strings.NewReader(`{"model":"qwen2.5-7b-instruct","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()

	body, readErr := io.ReadAll(resp.Body)
	events := fakelmstudio.ParseSSEStream(string(body))

	if len(events) != k {
		t.Errorf("received %d events, want %d before the drop", len(events), k)
	}
	for _, e := range events {
		if e.Done {
			t.Error("truncated stream must not contain data: [DONE]")
		}
	}
	// The abrupt close should surface as a transport error rather than a clean
	// EOF; a clean EOF would be indistinguishable from a complete short stream.
	if readErr == nil {
		t.Error("expected an unexpected-EOF style read error from the abrupt close")
	}
}

// TestChunkDelayIsObservable: the injected delay must actually pace the wire,
// otherwise a downstream measurement of incremental passthrough proves nothing.
func TestChunkDelayIsObservable(t *testing.T) {
	const delay = 40 * time.Millisecond
	node := fakelmstudio.New(t, fakelmstudio.Config{ChunkDelay: delay})

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		node.URL()+"/v1/chat/completions",
		strings.NewReader(`{"model":"qwen2.5-7b-instruct","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	start := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()

	buf := make([]byte, 4096)
	n, err := resp.Body.Read(buf)
	firstChunk := time.Since(start)
	if err != nil && n == 0 {
		t.Fatalf("read first chunk: %v", err)
	}

	// The first event is emitted with no delay, so it must arrive promptly.
	if firstChunk > delay {
		t.Errorf("first chunk took %v, want under the %v inter-chunk delay", firstChunk, delay)
	}

	_, _ = io.Copy(io.Discard, resp.Body)
	total := time.Since(start)

	// Nine recorded events means eight inter-chunk gaps.
	minExpected := 4 * delay
	if total < minExpected {
		t.Errorf("whole stream took %v, want at least %v; the delay was not applied", total, minExpected)
	}
}

// TestConnectionRefused: the address is reserved but nothing listens, which is
// how a switched-off box behaves.
func TestConnectionRefused(t *testing.T) {
	node := fakelmstudio.New(t, fakelmstudio.Config{Mode: fakelmstudio.ModeConnectionRefused})

	_, err := http.Get(node.URL() + "/v1/models") //nolint:noctx // dial failure is the assertion
	if err == nil {
		t.Fatal("expected the dial to be refused")
	}

	var opErr *net.OpError
	if !errors.As(err, &opErr) {
		t.Errorf("err = %v, want a net.OpError from the refused dial", err)
	}
}

// TestStopAndStartReusesAddress underpins the down-then-recovered suites: the
// router's configuration must stay valid across the outage.
func TestStopAndStartReusesAddress(t *testing.T) {
	node := fakelmstudio.New(t, fakelmstudio.Config{Name: "flappy"})
	url := node.URL()

	if resp, _ := get(t, url+"/v1/models"); resp.StatusCode != http.StatusOK {
		t.Fatalf("status before stop = %d, want 200", resp.StatusCode)
	}

	node.Stop()
	if _, err := http.Get(url + "/v1/models"); err == nil { //nolint:noctx // dial failure is the assertion
		t.Error("expected the dial to fail while the node is stopped")
	}

	node.Start()
	if node.URL() != url {
		t.Errorf("address changed across restart: %s -> %s", url, node.URL())
	}
	if resp, _ := get(t, url+"/v1/models"); resp.StatusCode != http.StatusOK {
		t.Errorf("status after restart = %d, want 200", resp.StatusCode)
	}
}

// TestSetModelsIsObservable underpins the dynamic-discovery suite.
func TestSetModelsIsObservable(t *testing.T) {
	node := fakelmstudio.New(t, fakelmstudio.Config{Models: []string{"model-a"}})

	_, before := get(t, node.URL()+"/v1/models")
	if !strings.Contains(string(before), "model-a") || strings.Contains(string(before), "model-b") {
		t.Fatalf("unexpected initial listing: %s", before)
	}

	node.SetModels([]string{"model-a", "model-b"})

	_, after := get(t, node.URL()+"/v1/models")
	if !strings.Contains(string(after), "model-b") {
		t.Errorf("listing did not pick up the new model: %s", after)
	}
}
