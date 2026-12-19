package fakelmstudio

import (
	"encoding/json"
	"io"
	"net/http"
	"time"
)

type chatRequest struct {
	Model  string `json:"model"`
	Stream bool   `json:"stream"`
}

func (n *Node) handleAPIV1Models(w http.ResponseWriter, r *http.Request) {
	n.record(RecordedRequest{At: time.Now(), Method: r.Method, Path: r.URL.Path})

	_, models, _, _ := n.snapshot()

	resp := lmStudioV1ModelsResponse{Models: make([]lmStudioV1Model, 0, len(models))}
	for _, id := range models {
		entry := lmStudioV1Model{Type: "llm", Key: id}
		if parallel, loaded := n.slots[id]; loaded {
			entry.LoadedInstances = []lmStudioInstance{{ID: id, Config: struct {
				Parallel int `json:"parallel"`
			}{Parallel: parallel}}}
		}
		resp.Models = append(resp.Models, entry)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

func (n *Node) handleModels(w http.ResponseWriter, r *http.Request) {
	n.record(RecordedRequest{At: time.Now(), Method: r.Method, Path: r.URL.Path})

	_, models, _, _ := n.snapshot()

	resp := modelsResponse{Object: "list", Data: make([]modelEntry, 0, len(models))}
	for _, id := range models {
		// Reuse the fixture's entry shape so overriding ids never changes the
		// key set the conformance test compares against.
		entry := n.modelsTemplate
		entry.ID = id
		resp.Data = append(resp.Data, entry)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(DefaultFixtureStatus["models.json"])
	_ = json.NewEncoder(w).Encode(resp)
}

func (n *Node) handleChat(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)

	var req chatRequest
	_ = json.Unmarshal(body, &req)

	n.record(RecordedRequest{
		At:     time.Now(),
		Method: r.Method,
		Path:   r.URL.Path,
		Model:  req.Model,
		Stream: req.Stream,
	})

	mode, models, delay, chunkLimit := n.snapshot()

	if mode == ModeAcceptThenHang {
		n.hang(r)
		return
	}

	if !contains(models, req.Model) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(DefaultFixtureStatus["error_unknown_model.json"])
		_, _ = w.Write(n.unknownModel)
		return
	}

	// Hold the request open until the test releases it, so a slot-aware test can
	// keep a box's slot busy for as long as it likes and free it on demand.
	n.hold(r)

	if req.Stream {
		n.streamChat(w, r, mode, delay, chunkLimit)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(DefaultFixtureStatus["chat_completion.json"])
	_, _ = w.Write(n.chatBody)
}

// hang holds the request open without writing anything, until the client gives
// up or the node is closed. Returning normally would let net/http send a 200
// with an empty body, which is not the failure mode under test.
func (n *Node) hang(r *http.Request) {
	select {
	case <-r.Context().Done():
	case <-n.hung:
	}
}

// hold holds the request open without writing anything until the test releases
// it via the node's HoldChat channel, the client disconnects, or the node is
// closed. This keeps a box's slot busy for as long as the test wants.
func (n *Node) hold(r *http.Request) {
	if n.holdCh == nil {
		return
	}
	select {
	case <-n.holdCh:
	case <-r.Context().Done():
	case <-n.hung:
	}
}

func (n *Node) streamChat(w http.ResponseWriter, r *http.Request, mode Mode, delay time.Duration, chunkLimit int) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	flusher, canFlush := w.(http.Flusher)

	for i, ev := range n.sseEvents {
		if mode == ModeTruncatedStream && i >= chunkLimit {
			// Drop the connection mid-stream with no terminal `data: [DONE]`.
			// Hijacking is the only way to deny the client a clean chunked
			// terminator, which is what makes this distinguishable from a
			// short-but-complete stream.
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
				}
			}
			return
		}

		if delay > 0 && i > 0 {
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
		}

		if _, err := io.WriteString(w, ev+"\n\n"); err != nil {
			return
		}
		if canFlush {
			flusher.Flush()
		}
	}
}

func (n *Node) handleNotFound(w http.ResponseWriter, r *http.Request) {
	n.record(RecordedRequest{At: time.Now(), Method: r.Method, Path: r.URL.Path})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	_, _ = w.Write([]byte(`{"error":{"message":"Unexpected endpoint or method.","type":"invalid_request_error","param":null,"code":null}}`))
}

func contains(haystack []string, needle string) bool {
	for _, h := range haystack {
		if h == needle {
			return true
		}
	}
	return false
}
