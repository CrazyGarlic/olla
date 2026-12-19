# LM Studio fixtures

Recorded LM Studio wire responses, replayed by the `test/fakelmstudio` harness so
that conformance and resilience suites need no real node, no GPU and no
non-loopback network access.

Read [PROVENANCE.md](PROVENANCE.md) first. **The fixtures currently in this
directory are synthetic and UNVERIFIED.**

| File | What it is |
| --- | --- |
| `models.json` | `GET /v1/models` body |
| `chat_completion.json` | Non-streaming `POST /v1/chat/completions` body |
| `chat_completion_stream.sse` | Streaming `POST /v1/chat/completions` SSE transcript |
| `error_unknown_model.json` | Error body for a model id the node has never heard of |
| `error_model_not_loaded.json` | Error body for a known model that is not resident |

## Connection-refused is a harness mode, not a fixture

A node that is powered off, asleep, or not running LM Studio produces no HTTP
response at all. There is no body and no status line to record, so there is
nothing a fixture file could hold. TCP connection refused (or, for a sleeping
host, a connect timeout) is a transport-layer event and it is reproduced by the
harness rather than replayed from disk:

```go
node := fakelmstudio.New(t, fakelmstudio.Config{Mode: fakelmstudio.ModeConnectionRefused})
// node.URL() points at a port with nothing listening on it
```

`ModeConnectionRefused` binds an ephemeral port, records its address, then closes
the listener, so dials against `node.URL()` fail the same way they would against
a switched-off box. The distinct case of a host that accepts the TCP connection
and then never answers is `ModeAcceptThenHang`, which is a
different client outcome and is tested separately.

## Unknown model vs model not loaded

**Result: the two responses are distinguishable, and the router relies on that.**

Comparison of `error_unknown_model.json` against `error_model_not_loaded.json`:

| Aspect | Unknown model | Model not loaded |
| --- | --- | --- |
| HTTP status | 404 | 400 |
| `error.type` | `invalid_request_error` | `invalid_request_error` |
| `error.param` | `model` | `model` |
| `error.code` | `model_not_found` | `model_not_loaded` |
| JSON key set | identical | identical |

The key set is identical; the discriminators are the HTTP status and
`error.code`. Both are OpenAI-shaped, so mapping either one through the proxy
unchanged keeps the OpenAI error contract, and the router does not need to synthesise its own
error body for these two cases.

The routing consequence matters: only the **unknown model** case is
one the router can pre-empt. Under strict routing the router already knows which
models each node advertises, so a request for a model no node advertises is
refused at the router without any node being contacted. Model-not-loaded cannot
be pre-empted, because whether a model is resident is not something
`/v1/models` reports; that error has to come back from the node and be passed
through.

**This comparison is UNVERIFIED** for the same reason the fixtures are. Both
status codes and the exact `error.code` strings are the highest-value things to
confirm on real capture, because the table above is what the error-mapping tests
assert against.
