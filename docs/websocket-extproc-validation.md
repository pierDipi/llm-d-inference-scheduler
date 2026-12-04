# WebSocket ext_proc Validation

This document describes the Envoy, EPP, and receiver configuration used to
validate transparent RFC 6455 WebSocket forwarding through the HTTP external
processing filter. The focused E2E spec is
`WebSocket ext_proc` in `test/e2e/websocket_test.go`.

## Validated topology

The E2E case uses the standalone chart's default sidecar topology:

```text
WebSocket client
    |
    | HTTP/1.1 GET /v1/realtime with Upgrade: websocket
    v
Envoy HTTP connection manager
    |
    | ext_proc gRPC, request and response body modes FULL_DUPLEX_STREAMED
    v
EPP
    |
    | x-gateway-destination-endpoint header
    v
Envoy original destination cluster
    |
    | upgraded WebSocket connection
    v
websocket-echo receiver
```

Envoy performs the HTTP upgrade and then passes post-101 WebSocket bytes to
EPP as request and response body chunks. An open upgraded session has no HTTP
`EndOfStream`. EPP treats a complete RFC 6455 close frame in either direction
as the session terminal signal. If Envoy cancels the `ext_proc` stream without
a close frame, the EPP stream cleanup path releases accounting.

## Envoy configuration

The standalone chart renders the configuration used by this validation:

- Routes accept `upgrade_type: websocket`.
- Scheduled and fallback routes use `timeout: 86400s` and
  `idle_timeout: 86400s`.
- The `envoy.filters.http.ext_proc` filter sends request and response headers.
- Request and response body modes are `FULL_DUPLEX_STREAMED`.
- Request and response trailer modes are `SEND`.
- The ext_proc gRPC service timeout is `10s`.
- `message_timeout` is `1000s` from
  `router.proxy.extProcMessageTimeout`.

The relevant template is in
`config/charts/llm-d-router-standalone/values.yaml`. The gRPC service timeout
is not a session lifetime limit in this mode. A direct NodePort validation held
an open WebSocket session for approximately 15 seconds, and the focused E2E
case sends both small and 5 MiB frames through the same configuration.

## EPP configuration

The E2E case installs `test/e2e/testdata/configs/websocket.yaml`:

```yaml
apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
- type: openai-parser
- type: inflight-load-producer
- type: token-load-scorer
- type: max-score-picker
- type: single-profile-handler
requestHandler:
  parsers:
  - pluginRef: openai-parser
schedulingProfiles:
- name: default
  plugins:
  - pluginRef: token-load-scorer
  - pluginRef: max-score-picker
```

Configuration loading adds the default metrics data source and extractor used
by the in-flight load producer.

EPP applies these WebSocket semantics:

1. It requires the upgrade request to use HTTP `GET`.
2. It schedules the handshake through the normal Director path.
3. It removes non-decode-capable endpoints from the candidate set.
4. It supplies an empty rendered streaming request body, so model and
   objective routing remain active while WebSocket frames are not parsed as an
   HTTP prompt.
5. It forwards request and response frame bytes unchanged and splits each
   returned mutation at the 62,000-byte streamed-chunk limit used by the shared
   Envoy body helpers.
6. It reassembles RFC 6455 frame headers across arbitrary body chunk
   boundaries and detects a complete close frame in either direction.
7. It treats response `EndOfStream` as terminal even when no RFC 6455 close
   frame was observed.
8. It releases in-flight request accounting on a close frame, response
   `EndOfStream`, or `ext_proc` cancellation.

This validation covers request-count and endpoint-load accounting. It does not
infer token counts from WebSocket messages. `llm_d_epp_inflight_tokens` remains
zero for the session. Protocol-specific token accounting requires an Omni
realtime or speech-stream frame parser.

## Receiver configuration

The E2E case creates one `websocket-echo` Deployment. It uses the same local
EPP development image, which contains `/app/websocket-echo`.

The receiver settings that participate in routing are:

```yaml
metadata:
  labels:
    app: food-review-inference-pool
    llm-d.ai/component: websocket-echo
    llm-d.ai/role: decode
spec:
  containers:
  - name: websocket-echo
    image: ghcr.io/llm-d/llm-d-router-endpoint-picker:dev
    command: [/app/websocket-echo]
    args: [--listen-address=:8000]
    ports:
    - name: http
      containerPort: 8000
```

The chart's model-server selector is `app: food-review-inference-pool`, and
its target port is `8000`. The receiver serves:

- `GET /health` for readiness and liveness probes.
- `GET /metrics` with vLLM-compatible gauges for the metrics data source.
- `GET /v1/models`.
- `POST /v1/completions` with a fixed completion response.
- `GET /v1/realtime` as a WebSocket echo endpoint.

The WebSocket client sends the `x-llm-d-model-name-rewrite: food-review`
header with the upgrade request.

## Reproduce the E2E validation

Run the commands from the repository root.

Build the local EPP image with the test receiver enabled. The build argument
defaults to `false`, so normal EPP image builds omit `websocket-echo`:

```sh
make image-build-epp WEBSOCKET_ECHO_ENABLED=true
```

If the simulator and sidecar images are not already present locally, pull the
third-party images without replacing the local EPP image:

```sh
env PULL_EPP_IMAGE=false make image-pull
```

Use an existing kind cluster named `e2e-tests`, or create one:

```sh
kind create cluster --name e2e-tests
```

Load the local EPP image:

```sh
kind load docker-image ghcr.io/llm-d/llm-d-router-endpoint-picker:dev \
  --name e2e-tests
```

Run the focused spec against the existing cluster:

```sh
env K8S_CONTEXT=kind-e2e-tests \
  NAMESPACE=websocket-extproc-validation \
  E2E_PORT=30180 \
  E2E_METRICS_PORT=32190 \
  E2E_KEEP_CLUSTER_ON_FAILURE=false \
  go run github.com/onsi/ginkgo/v2/ginkgo run \
    --procs=1 \
    --focus='WebSocket ext_proc' \
    ./test/e2e
```

Select host ports that are free on the machine running the test. When
`K8S_CONTEXT` is set, the suite forwards those local ports to the router and
EPP metrics Service. The successful validation run reported:

```text
Ran 1 of 54 Specs
SUCCESS! -- 1 Passed | 0 Failed | 0 Pending | 53 Skipped
```

The suite creates and deletes the namespace and cluster-scoped CRDs used by
the case.

## Assertions

The focused E2E spec verifies:

| Check | Expected result |
|---|---|
| Ordinary HTTP completion | Returns `normal response` |
| Handshake scheduling | `token-load-scorer` count increases by one |
| Small frame | Client payload is echoed byte-for-byte |
| 5 MiB frame | Client payload is echoed byte-for-byte |
| Request re-chunking | Every returned request-body mutation is at most 62,000 bytes and the concatenated bytes match the input |
| Frame rescheduling | Scorer count does not change for data frames |
| Open-session request accounting | `llm_d_epp_inflight_requests` is `1` |
| Open-session token accounting | `llm_d_epp_inflight_tokens` is `0` |
| Open-session running requests | `llm_d_epp_request_running` is `1` |
| Close-frame release | Request and running-request gauges return to `0` |
| Close-frame token release | `llm_d_epp_inflight_tokens` remains `0` |

The test reads EPP metrics from the local metrics port. During an open
session, the relevant values are:

```text
llm_d_epp_inflight_requests ... 1
llm_d_epp_inflight_tokens ... 0
llm_d_epp_request_running ... 1
```

After the client sends a complete close frame:

```text
llm_d_epp_inflight_requests ... 0
llm_d_epp_inflight_tokens ... 0
llm_d_epp_request_running ... 0
```

Envoy access logs for the large-frame run show the upgraded request as HTTP
`101`, include an upstream receiver address, and report approximately
`5242906` bytes sent before downstream disconnect. The value includes the
WebSocket frame and connection overhead around the 5 MiB application payload.

## Additional focused checks

Run the focused hermetic `ext_proc` tests:

```sh
make test-integration-hermetic \
  PATTERN='TestWebSocket(UpgradeInFlightAccounting|RealtimeRequestShapes|ConcurrentInFlightAccounting|HandshakeUsesTokenLoadScorer|FullDuplexInterleaving)'
```

These tests drive EPP's gRPC server directly.

| Test | Verified behavior |
|---|---|
| `TestWebSocketUpgradeInFlightAccounting` | Normal HTTP handling, one scorer invocation for the handshake, masked and unmasked 5 MiB frames, arbitrary chunk boundaries, response re-chunking, byte preservation, and accounting release |
| `TestWebSocketRealtimeRequestShapes` | Valid Omni realtime JSON events, 128 KiB binary audio, fragmented text with an interleaved control frame, invalid JSON, empty text, and interleaved text and binary frames are forwarded byte-for-byte without rescheduling |
| `TestWebSocketConcurrentInFlightAccounting` | Three simultaneous sessions count as three in-flight and running requests, data frames do not reschedule, and each session releases independently on close |
| `TestWebSocketFullDuplexInterleaving` | Request-body, response-headers, and response-body messages arrive interleaved after the upgrade; both directions preserve byte order and accounting closes once |
| `TestWebSocketHandshakeUsesTokenLoadScorer` | A normal streaming request contributes 256 in-flight tokens to one of two endpoints, and the WebSocket handshake selects the other endpoint while contributing zero tokens |

The realtime shape matrix checks transport and accounting invariance. EPP does
not parse Omni realtime event semantics from those frames.

Run the focused race tests:

```sh
go test -race -count=1 \
  ./cmd/websocket-echo \
  ./pkg/epp/handlers \
  ./pkg/epp/requestcontrol
```

These checks cover the echo receiver, WebSocket close-frame parsing, frame
forwarding, cancellation cleanup, decode-only filtering, and scheduler
integration.
