# Fixture provenance

## Status: SYNTHETIC (UNVERIFIED)

**These fixtures were not captured from a running LM Studio node.** They were
hand-written from the documented LM Studio OpenAI-compatible wire format so that
the harness, the conformance test and the root /v1/models listing could be built and proven
end to end offline.

Every test that relies on these fixtures inherits this UNVERIFIED
status until the re-capture procedure below is run against a real node and the
files are replaced.

This is deliberate and safe: the conformance test in
`internal/app/handlers/handler_openai_root_test.go` compares the root
`/v1/models` response against `models.json` as the single source of truth. If a
real capture differs from what is recorded here, replacing the fixture makes the
test fail loudly and names the offending field. That is precisely the regression
detector wanted, so the fixtures being synthetic today does not
weaken it tomorrow.

## `api_v1_models.json`

| Field | Value |
| --- | --- |
| Source | LM Studio `GET /api/v1/models` (0.4+), a real capture |
| Capture date | 2026-09-28 |
| Server address | Not recorded, kept anonymous |
| Trimmed to | 2 of the original entries: the one loaded LLM and one unloaded embedding model |
| Verified | YES - live capture, trimmed in place |

The full response listed thirteen models with the same shape; every other entry
was an unloaded model with `loaded_instances: []`. Only two were kept so the slot
parser has a small, representative body to run against.

The loaded LLM reported `"parallel": 4` (LM Studio's default for Max Concurrent
Predictions). Its instance `id`, its `key` and the name the client sends are all the
same string, which is what lets the slot table key it correctly. The embedding
model is unloaded (`loaded_instances: []`) so it contributes no slots.

This fixture is real, unlike the synthetic fixtures above, but it still carries
the anonymous-address caveat and a single box, so re-capturing from more than one
node would strengthen it.

## Capture environment (to be filled on real capture)

| Field | Value |
| --- | --- |
| LM Studio version | TBD - record exact build, eg `0.3.x (build n)` |
| Host OS / arch | TBD |
| Server address | TBD, eg `http://192.168.1.50:1234` |
| Chat model loaded | `qwen2.5-7b-instruct` (placeholder) |
| Embedding model loaded | `text-embedding-nomic-embed-text-v1.5` (placeholder) |
| Capture date | TBD |
| Captured by | TBD |

## Re-capture procedure

Run each command against a real LM Studio node with the models above loaded and
Just-In-Time loading left at its default. Write the raw response body to the
named file with no reformatting, so byte shape is preserved.

### `models.json`

```bash
curl -sS http://<node>:1234/v1/models > models.json
```

### `chat_completion.json`

```bash
curl -sS http://<node>:1234/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{
        "model": "qwen2.5-7b-instruct",
        "messages": [{"role": "user", "content": "What is the capital of France? Answer in one sentence."}],
        "temperature": 0,
        "stream": false
      }' > chat_completion.json
```

### `chat_completion_stream.sse`

`--no-buffer` matters. Without it curl may coalesce chunks and the recorded
inter-chunk framing stops being representative.

```bash
curl -sS --no-buffer http://<node>:1234/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{
        "model": "qwen2.5-7b-instruct",
        "messages": [{"role": "user", "content": "What is the capital of France? Answer in one sentence."}],
        "temperature": 0,
        "stream": true
      }' > chat_completion_stream.sse
```

### `error_unknown_model.json`

```bash
curl -sS http://<node>:1234/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model": "model-that-does-not-exist", "messages": [{"role": "user", "content": "hi"}]}' \
  -D headers_unknown_model.txt > error_unknown_model.json
```

Record the HTTP status line from `headers_unknown_model.txt` in the table below.

### `error_model_not_loaded.json`

Unload every model in LM Studio, disable Just-In-Time loading in Server
settings, then:

```bash
curl -sS http://<node>:1234/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model": "qwen2.5-7b-instruct", "messages": [{"role": "user", "content": "hi"}]}' \
  -D headers_model_not_loaded.txt > error_model_not_loaded.json
```

## Recorded HTTP status codes

| Fixture | Status | Verified |
| --- | --- | --- |
| `models.json` | 200 | NO - assumed |
| `chat_completion.json` | 200 | NO - assumed |
| `chat_completion_stream.sse` | 200 | NO - assumed |
| `error_unknown_model.json` | 404 | NO - assumed |
| `error_model_not_loaded.json` | 400 | NO - assumed |

The harness reads these status codes from
`fakelmstudio.DefaultFixtureStatus`. Update both that map and this table
together on re-capture.

## Volatile fields

Fields that legitimately differ between two identical requests are listed in
`fakelmstudio.DefaultVolatileFields` and are excluded from fidelity comparison
by the harness. See the harness source for the current allowlist and the
rationale per field.
