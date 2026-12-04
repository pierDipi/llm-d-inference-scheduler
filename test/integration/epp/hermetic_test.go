/*
Copyright 2025 The Kubernetes Authors.
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package epp contains integration tests for the Endpoint Picker extension.
package epp

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	configPb "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	envoyTypePb "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/testing/protocmp"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/llm-d/llm-d-router/pkg/common/envoy"
	"github.com/llm-d/llm-d-router/pkg/common/observability/tracing"
	reqcommon "github.com/llm-d/llm-d-router/pkg/common/request"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/scorer/tokenload"
	"github.com/llm-d/llm-d-router/pkg/epp/metadata"
	fwkepp "github.com/llm-d/llm-d-router/test/framework/epp"
	eppharness "github.com/llm-d/llm-d-router/test/framework/epp/harness"
)

const (
	modelSheddable                  = "sql-lora-sheddable"
	modelSheddableTarget            = "sql-lora-1fdg3"
	modelDirect                     = "direct-model"
	modelToBeWritten                = "model-to-be-rewritten"
	modelAfterRewrite               = "rewritten-model"
	inferenceObjectiveWithPriority4 = "inference-objective-with-priority-4"
)

func TestMain(m *testing.M) { os.Exit(eppharness.Run(m)) }

func TestFullDuplexStreamed_KubeInferenceObjectiveRequest(t *testing.T) {
	// executionModes defines the permutations of EPP deployment modes to test.
	executionModes := []struct {
		name               string
		mode               eppharness.RunMode
		standaloneStrategy eppharness.StandaloneStrategy
	}{
		{name: "Standard", mode: eppharness.ModeStandard},
		{name: "Standalone-NoCRD", mode: eppharness.ModeStandalone, standaloneStrategy: eppharness.StrategyNoCRD},
		{name: "Standalone-WithCRD", mode: eppharness.ModeStandalone, standaloneStrategy: eppharness.StrategyWithCRD},
	}

	for _, executionMode := range executionModes {
		t.Run(executionMode.name, func(t *testing.T) {
			// Determine if we are running in the standalone mode without CRDs
			isNoCRD := executionMode.mode == eppharness.ModeStandalone && executionMode.standaloneStrategy == eppharness.StrategyNoCRD

			// Helper function to override priority to 0 when in NoCRD mode
			prio := func(p int) int {
				if isNoCRD {
					return 0
				}
				return p
			}

			hermeticTests := []testCase{
				{
					name:     "select lora despite higher kv cache (affinity)",
					requests: fwkepp.ReqLLM(eppharness.Logger(), "test3", modelSQLLora, modelSQLLoraTarget),
					pods: []eppharness.PodState{
						eppharness.P(0, 10, 0.2, "foo", "bar"),
						eppharness.P(1, 10, 0.4, "foo", modelSQLLoraTarget), // Winner (Affinity overrides KV)
						eppharness.P(2, 10, 0.3, "foo"),
					},
					wantResponses: ExpectRouteTo("192.168.1.2:8000", modelSQLLoraTarget, "test3", prio(2)),
					wantMetrics: map[string]string{
						"llm_d_epp_request_total": eppharness.CleanMetric(eppharness.MetricReqTotal(modelSQLLora, modelSQLLoraTarget, prio(2))),
					},
				},
				{
					name: "passthrough parser success",
					configText: `
apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - type: queue-scorer
  - type: kv-cache-utilization-scorer
  - type: passthrough-parser
  - type: mock-metrics-source
  - type: core-metrics-extractor
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
      - pluginRef: kv-cache-utilization-scorer
requestHandler:
  parsers:
  - pluginRef: passthrough-parser
dataLayer:
  injectDefaults: false
  sources:
  - pluginRef: mock-metrics-source
`,
					requests: fwkepp.ReqRaw(
						map[string]string{
							"hi":                         "mom",
							reqcommon.RequestIDHeaderKey: "test-request-id",
							metadata.ObjectiveKey:        modelMyModel, // With passthrough parser, the objective key can still be used to specify priority.
						},
						"passthrough-parser",
					),
					pods: []eppharness.PodState{
						eppharness.P(0, 3, 0.2),
						eppharness.P(1, 0, 0.1), // Winner
						eppharness.P(2, 10, 0.2),
					},
					wantResponses: ExpectPassthroughRouteTo("192.168.1.2:8000", []byte("passthrough-parser")),
					wantMetrics: map[string]string{
						"llm_d_epp_request_total":   eppharness.CleanMetric(eppharness.MetricReqTotal("", "", prio(2))),
						"llm_d_epp_ready_endpoints": eppharness.CleanMetric(eppharness.MetricReadyPods(3)),
					},
				},
				{
					name:     "do not shed requests by default",
					requests: fwkepp.ReqLLM(eppharness.Logger(), "test4", modelSQLLora, modelSQLLoraTarget),
					pods: []eppharness.PodState{
						eppharness.P(0, 6, 0.2, "foo", "bar", modelSQLLoraTarget), // Winner (Lowest saturated)
						eppharness.P(1, 0, 0.85, "foo"),
						eppharness.P(2, 10, 0.9, "foo"),
					},
					wantResponses: ExpectRouteTo("192.168.1.1:8000", modelSQLLoraTarget, "test4", prio(2)),
					wantMetrics: map[string]string{
						"llm_d_epp_request_total": eppharness.CleanMetric(eppharness.MetricReqTotal(modelSQLLora, modelSQLLoraTarget, prio(2))),
					},
				},

				// --- Error Handling & Edge Cases ----
				{
					name: "invalid json body",
					requests: fwkepp.ReqRaw(
						map[string]string{"hi": "mom"},
						"no healthy upstream",
					),
					pods: []eppharness.PodState{
						eppharness.P(0, 0, 0.2, "foo", "bar"),
					},
					wantResponses: ExpectReject(
						envoyTypePb.StatusCode_BadRequest,
						"error extracting request body: invalid character 'o' in literal null (expecting 'u')",
					),
				},
				{
					name: "split body across chunks",
					requests: fwkepp.ReqRaw(
						map[string]string{
							"hi":                         "mom",
							metadata.ObjectiveKey:        modelSheddable,
							metadata.ModelNameRewriteKey: modelSheddableTarget,
							reqcommon.RequestIDHeaderKey: "test-request-id",
						},
						`{"max_tokens":100,"model":"sql-lo`,
						`ra-sheddable","prompt":"test6","temperature":0}`,
					),
					pods: []eppharness.PodState{
						eppharness.P(0, 4, 0.2, "foo", "bar", modelSheddableTarget),
						eppharness.P(1, 4, 0.85, "foo", modelSheddableTarget),
					},
					wantResponses: ExpectRouteTo("192.168.1.1:8000", modelSheddableTarget, "test6", prio(0)),
					wantMetrics: map[string]string{
						"llm_d_epp_request_total": eppharness.CleanMetric(eppharness.MetricReqTotal(modelSheddable, modelSheddableTarget, prio(0))),
					},
				},
				{
					name: "images edits: multipart body split across chunks, routed unchanged",
					requests: fwkepp.ReqRaw(
						map[string]string{
							":path":                      "/v1/images/edits",
							"content-type":               "multipart/form-data; boundary=" + imagesEditsBoundary,
							reqcommon.RequestIDHeaderKey: "test-request-id",
						},
						imagesEditsBody[:40],
						imagesEditsBody[40:],
					),
					pods: []eppharness.PodState{
						eppharness.P(0, 3, 0.2),
						eppharness.P(1, 0, 0.1), // Winner (Low Queue, Low KV)
						eppharness.P(2, 10, 0.2),
					},
					wantResponses: expectImagesEditsRouteTo("192.168.1.2:8000"),
				},
				{
					name: "images edits: non-multipart content-type rejected",
					requests: fwkepp.ReqRaw(
						map[string]string{
							":path":        "/v1/images/edits",
							"content-type": "application/json",
						},
						`{"model":"my-model","prompt":"edit"}`,
					),
					wantResponses: ExpectReject(envoyTypePb.StatusCode_BadRequest,
						"images edits request must have a multipart/form-data content-type"),
				},
				{
					name:               "no backend pods available",
					requests:           fwkepp.ReqHeaderOnly(map[string]string{"content-type": "application/json"}),
					pods:               nil,
					wantResponses:      ExpectRejectNoEndpoints(),
					ignoreErrorMessage: true,
				},
				{
					name: "request missing model field",
					requests: fwkepp.ReqRaw(
						map[string]string{"content-type": "application/json"},
						`{"prompt":"hello world"}`,
					),
					wantResponses: ExpectReject(envoyTypePb.StatusCode_BadRequest,
						"model not found in request body"),
				},
				{
					name: "messages API rejection uses the Anthropic envelope",
					requests: fwkepp.ReqRaw(
						map[string]string{":path": "/v1/messages", "content-type": "application/json"},
						`{"model":"my-model","max_tokens":8}`,
					),
					wantResponses: ExpectRejectAnthropic(envoyTypePb.StatusCode_BadRequest,
						"no parser registered matching path suffix for: /v1/messages"),
				},

				// --- Subsetting & Metadata ---
				{
					name: "subsetting: select best from subset",
					// Only pods in the subset list are eligible.
					requests: ReqSubset("test2", modelSQLLora, modelSQLLoraTarget,
						"192.168.1.1:8000", "192.168.1.2:8000", "192.168.1.3:8000"),
					pods: []eppharness.PodState{
						eppharness.P(0, 0, 0.2, "foo"),
						eppharness.P(1, 0, 0.1, "foo", modelSQLLoraTarget), // Winner (Low Queue + Matches Subset)
						eppharness.P(2, 10, 0.2, "foo"),
					},
					wantResponses: ExpectRouteTo("192.168.1.2:8000", modelSQLLoraTarget, "test2", prio(2)),
				},
				{
					name:     "subsetting: partial match",
					requests: ReqSubset("test2", modelSQLLora, modelSQLLoraTarget, "192.168.1.3:8000"),
					pods: []eppharness.PodState{
						eppharness.P(0, 0, 0.2, "foo"),
						eppharness.P(1, 0, 0.1, "foo", modelSQLLoraTarget),
						eppharness.P(2, 10, 0.2, "foo"), // Winner (Matches Subset, despite load)
					},
					wantResponses: ExpectRouteTo("192.168.1.3:8000", modelSQLLoraTarget, "test2", prio(2)),
				},
				{
					name:     "subsetting: no pods match",
					requests: ReqSubset("test2", modelSQLLora, modelSQLLoraTarget, "192.168.1.99:8000"),
					pods: []eppharness.PodState{
						eppharness.P(0, 0, 0.2, "foo"),
						eppharness.P(1, 0, 0.1, "foo", modelSQLLoraTarget),
					},
					wantResponses:      ExpectRejectNoEndpoints(),
					ignoreErrorMessage: true,
				},

				// --- Request Modification (Passthrough & Rewrite) ---
				{
					name: "passthrough: model not in objectives",
					requests: fwkepp.ReqRaw(
						map[string]string{
							"hi":                         "mom",
							metadata.ObjectiveKey:        modelDirect,
							metadata.ModelNameRewriteKey: modelDirect,
							reqcommon.RequestIDHeaderKey: "test-request-id",
						},
						`{"max_tokens":100,"model":"direct-`,
						`model","prompt":"test6","temperature":0}`,
					),
					pods: []eppharness.PodState{
						eppharness.P(0, 4, 0.2, "foo", "bar", modelSheddableTarget),
					},
					wantResponses: ExpectRouteTo("192.168.1.1:8000", modelDirect, "test6", prio(2)),
					wantMetrics: map[string]string{
						"llm_d_epp_request_total": eppharness.CleanMetric(eppharness.MetricReqTotal(modelDirect, modelDirect, prio(2))),
					},
				},
				{
					name:     "rewrite request model",
					requests: fwkepp.ReqLLM(eppharness.Logger(), "test-rewrite", modelToBeWritten, modelToBeWritten),
					pods: []eppharness.PodState{
						eppharness.P(0, 0, 0.1, "foo", modelAfterRewrite),
					},
					wantResponses: ExpectRouteTo("192.168.1.1:8000", modelAfterRewrite, "test-rewrite", prio(0)),
					wantMetrics: map[string]string{
						"llm_d_epp_request_total": eppharness.CleanMetric(eppharness.MetricReqTotal(modelToBeWritten, modelAfterRewrite, prio(0))),
					},
					requiresCRDs: true,
				},
				{
					name: "protocol: simple GET (header only)",
					requests: fwkepp.ReqHeaderOnly(map[string]string{
						"content-type": "text/event-stream",
						"status":       "200",
					}),
					pods:          []eppharness.PodState{eppharness.P(0, 0, 0, "foo")},
					wantResponses: nil,
				},
				{
					name: "protocol: websocket upgrade forwards frames",
					requests: append(
						websocketUpgradeRequests(nil, []byte{0x81, 0x02, 'h', 'i'}),
						websocketResponseRequests([]byte{0x88, 0x02, 0x03, 0xe8})...,
					),
					pods: []eppharness.PodState{eppharness.P(0, 0, 0, "foo")},
					wantResponses: expectWebSocketRoute(
						"192.168.1.1:8000",
						[]byte{0x81, 0x02, 'h', 'i'},
						[]byte{0x88, 0x02, 0x03, 0xe8},
					),
					wantMetrics: map[string]string{
						"llm_d_epp_request_total": eppharness.CleanMetric(eppharness.MetricReqTotal("", "", 0)),
					},
				},

				// --- Response Processing (Buffering & Streaming) ---
				{
					name: "response buffering: multi-chunk JSON",
					requests: ReqResponseOnly(
						map[string]string{"content-type": "application/json"},
						`{"max_tokens":100,"model":"sql-lo`,
						`ra-sheddable","prompt":"test6","temperature":0}`,
					),
					pods: []eppharness.PodState{eppharness.P(0, 4, 0.2, modelSheddableTarget)},
					wantResponses: ExpectBufferResp(
						fmt.Sprintf(`{"max_tokens":100,"model":%q,"prompt":"test6","temperature":0}`, modelSheddable),
						"application/json"),
				},
				{
					name: "response buffering: invalid JSON",
					requests: ReqResponseOnly(
						map[string]string{"content-type": "application/json"},
						"no healthy upstream",
					),
					pods:          []eppharness.PodState{eppharness.P(0, 4, 0.2, modelSheddableTarget)},
					wantResponses: ExpectBufferResp("no healthy upstream", "application/json"),
				},
				{
					name: "response buffering: empty EOS chunk (JSON)",
					requests: ReqResponseOnly(
						map[string]string{"content-type": "application/json"},
						`{"max_tokens":100,"model":"sql-lora-sheddable","prompt":"test6","temperature":0}`,
						"",
					),
					pods: []eppharness.PodState{eppharness.P(0, 4, 0.2, modelSheddableTarget)},
					wantResponses: ExpectBufferResp(
						fmt.Sprintf(`{"max_tokens":100,"model":%q,"prompt":"test6","temperature":0}`, modelSheddable),
						"application/json"),
				},
				{
					name: "response streaming: SSE token counting",
					requests: ReqResponseOnly(
						map[string]string{"content-type": "text/event-stream", "status": "200"},
						// Chunk 1: Simulate a standard data chunk.
						`data: {}`,
						// Chunk 2: Usage data + DONE signal.
						`data: {"usage":{"prompt_tokens":7,"total_tokens":17,"completion_tokens":10}}`+"\n"+`data: [DONE]`,
						"", // EndOfStream
					),
					pods:         []eppharness.PodState{eppharness.P(0, 4, 0.2, modelSheddableTarget)},
					waitForModel: modelSheddable,
					wantResponses: ExpectStreamResp(
						`data: {}`,
						`data: {"usage":{"prompt_tokens":7,"total_tokens":17,"completion_tokens":10}}`+"\n"+`data: [DONE]`,
						"",
					),
					// Labels are empty because we skipped the Request phase.
					wantMetrics: map[string]string{},
				},
			}
			tests := append(commonTestCases(prio), hermeticTests...)

			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					if isNoCRD && tc.requiresCRDs {
						t.Skipf("Skipping test %q: requires CRDs, but running in standalone without crd executionMode", tc.name)
					}

					ctx := t.Context()

					var h *eppharness.TestHarness
					var harnessOpts []eppharness.HarnessOption

					if len(tc.wantSpans) > 0 {
						harnessOpts = append(harnessOpts, eppharness.WithTracing())
					}

					if executionMode.mode == eppharness.ModeStandalone {
						harnessOpts = append(harnessOpts, eppharness.WithStandaloneMode(executionMode.standaloneStrategy))
					} else {
						harnessOpts = append(harnessOpts, eppharness.WithStandardMode())
					}

					if tc.configText != "" {
						harnessOpts = append(harnessOpts, eppharness.WithConfigText(tc.configText))
					}

					h = eppharness.NewTestHarness(ctx, t, harnessOpts...)

					if executionMode.mode == eppharness.ModeStandard || executionMode.standaloneStrategy == eppharness.StrategyWithCRD {
						h = h.WithBaseResources()
					}

					// In standalone runMode without crd, we cannot wait for an Objective CRD to sync as it doesn't exist.
					// We only wait for Pod discovery.
					modelToSync := tc.waitForModel
					if modelToSync == "" {
						modelToSync = modelMyModel
					}

					h.WithPods(tc.pods).WaitForSync(len(tc.pods), modelToSync)
					if len(tc.pods) > 0 {
						h.WaitForReadyPodsMetric(len(tc.pods))
					}

					responses, err := fwkepp.StreamedRequest(t, h.Client, tc.requests, len(tc.wantResponses))
					require.NoError(t, err)

					if len(tc.wantSpans) > 0 {
						setHeaders := responses[0].GetRequestHeaders().GetResponse().GetHeaderMutation().GetSetHeaders()
						require.NotEmpty(t, headerValue(setHeaders, "traceparent"), "expected traceparent when tracing is enabled")
						require.NotEmpty(t, headerValue(setHeaders, tracing.FairnessIDHandoffHeader), "expected the attribution handoff on a sampled trace")
						removeW3CTraceContextHeaders(responses)
						asUntracedAttributionHandoff(responses[0])
					}

					if diff := cmp.Diff(tc.wantResponses, responses,
						protocmp.Transform(),
						protocmp.SortRepeated(func(a, b *configPb.HeaderValueOption) bool {
							return a.GetHeader().GetKey() < b.GetHeader().GetKey()
						}),
						protocmp.SortRepeated(func(a, b string) bool { return a < b }),
						errorBodyOption(tc.ignoreErrorMessage),
					); diff != "" {
						t.Errorf("Response mismatch (-want +got): %v", diff)
					}

					if len(tc.wantMetrics) > 0 {
						h.ExpectMetrics(tc.wantMetrics)
					}
					if len(tc.wantSpans) > 0 {
						// Close the stream so the server finishes processing and ends the root span
						_ = h.Client.CloseSend()

						assert.Eventually(t, func() bool {
							spans := h.GetSpans()
							recordedSpans := make(map[string]bool)
							for _, s := range spans {
								recordedSpans[s.Name] = true
							}

							for _, want := range tc.wantSpans {
								if !recordedSpans[want] {
									return false
								}
							}
							return true
						}, 5*time.Second, 50*time.Millisecond, "Expected spans %v not found", tc.wantSpans)
					}
				})
			}
		})
	}
}

func TestWebSocketUpgradeInFlightAccounting(t *testing.T) {
	configText := `
apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
- type: openai-parser
- type: mock-metrics-source
- type: core-metrics-extractor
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
dataLayer:
  injectDefaults: false
  sources:
  - pluginRef: mock-metrics-source
`
	h := eppharness.NewTestHarness(
		t.Context(),
		t,
		eppharness.WithStandardMode(),
		eppharness.WithConfigText(configText),
	).WithBaseResources()
	pods := []eppharness.PodState{eppharness.P(0, 0, 0.1, modelMyModelTarget)}
	h.WithPods(pods).WaitForSync(len(pods), modelMyModel).WaitForMetricsDelivery()

	pluginCallsBefore := tokenLoadScorerSampleCount(t)
	normalResponseBody := `{"normal":"response"}`
	normalRequests := append(
		fwkepp.ReqLLM(eppharness.Logger(), "normal request", modelMyModelTarget, modelMyModelTarget),
		ReqResponseOnly(map[string]string{"content-type": "application/json"}, normalResponseBody)...,
	)
	normalRequestBody := normalRequests[1].GetRequestBody().GetBody()
	normalWantResponses := append(
		fwkepp.NewRequestBufferedResponse(
			"192.168.1.1:8000",
			normalRequestBody,
			&configPb.HeaderValueOption{Header: &configPb.HeaderValue{Key: "hi", RawValue: []byte("mom")}},
			&configPb.HeaderValueOption{Header: &configPb.HeaderValue{
				Key:      reqcommon.RequestIDHeaderKey,
				RawValue: []byte("test-request-id"),
			}},
		),
		ExpectBufferResp(normalResponseBody, "application/json")...,
	)
	responses, err := fwkepp.StreamedRequest(t, h.Client, normalRequests, len(normalWantResponses))
	require.NoError(t, err)
	require.Empty(t, cmp.Diff(normalWantResponses, responses,
		protocmp.Transform(),
		protocmp.SortRepeated(func(a, b *configPb.HeaderValueOption) bool {
			return a.GetHeader().GetKey() < b.GetHeader().GetKey()
		}),
		protocmp.SortRepeated(func(a, b string) bool { return a < b }),
	), "normal HTTP request and response mismatch")

	pluginCallsAfterNormal := tokenLoadScorerSampleCount(t)
	require.Equal(t, pluginCallsBefore+1, pluginCallsAfterNormal,
		"the normal request must invoke the configured scheduler scorer")
	h.ExpectMetrics(map[string]string{
		"llm_d_epp_request_total": eppharness.CleanMetric(eppharness.MetricReqTotal(modelMyModelTarget, modelMyModelTarget, 0)),
	})
	require.NoError(t, h.Client.CloseSend())

	requestFrame := []byte{0x81, 0x02, 'h', 'i'}
	upgradeHeaders := map[string]string{
		":method":                    http.MethodGet,
		":path":                      "/v1/realtime",
		reqcommon.RequestIDHeaderKey: "test-request-id",
		metadata.ModelNameRewriteKey: modelMyModelTarget,
		"connection":                 "Upgrade",
		"upgrade":                    "websocket",
	}
	websocketClient, err := extProcPb.NewExternalProcessorClient(h.GRPCConn()).Process(t.Context())
	require.NoError(t, err)
	responses, err = fwkepp.StreamedRequest(t, websocketClient, websocketUpgradeRequests(upgradeHeaders, requestFrame), 2)
	require.NoError(t, err)
	require.Len(t, responses, 2)
	require.Equal(t, requestFrame, responses[1].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody())

	pluginCallsAfterWebSocket := tokenLoadScorerSampleCount(t)
	require.Equal(t, pluginCallsAfterNormal+1, pluginCallsAfterWebSocket,
		"the WebSocket handshake must invoke the configured scheduler scorer")
	h.ExpectMetrics(map[string]string{
		"llm_d_epp_inflight_requests": inFlightMetric(h.Namespace, 1),
		"llm_d_epp_inflight_tokens":   inFlightTokenMetric(h.Namespace),
		"llm_d_epp_request_running":   runningRequestMetric(1),
		"llm_d_epp_request_total": eppharness.CleanMetric(fmt.Sprintf(`
# HELP llm_d_epp_request_total [ALPHA] Total number of processed requests.
# TYPE llm_d_epp_request_total counter
llm_d_epp_request_total{api_surface="unknown",fairness_id="default-flow",model_name=%q,priority="0",target_model_name=%q} 2
`, modelMyModelTarget, modelMyModelTarget)),
	})

	closeFrame := []byte{0x88, 0x02, 0x03, 0xe8}
	largePayload := make([]byte, 5<<20)
	for i := range largePayload {
		largePayload[i] = byte(i)
	}
	largeRequestChunks := splitWebSocketFrame(websocketTextFrame(largePayload, true), 64<<10)
	largeRequestRequests := make([]*extProcPb.ProcessingRequest, 0, len(largeRequestChunks))
	for _, chunk := range largeRequestChunks {
		largeRequestRequests = append(largeRequestRequests, websocketRequestBody(chunk))
	}
	expectedLargeRequestReplies := expectedWebSocketBodyReplies(largeRequestChunks)
	responses, err = streamWebSocketChunks(t, websocketClient, largeRequestRequests, expectedLargeRequestReplies)
	require.NoError(t, err)
	require.Len(t, responses, expectedLargeRequestReplies)
	forwardedRequest := flattenWebSocketRequestBodyResponses(responses)
	for _, response := range responses {
		require.LessOrEqual(t,
			len(response.GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody()),
			envoy.BodyByteLimit, "large request forwarding must respect Envoy's streamed-chunk limit")
	}
	require.True(t, bytes.Equal(joinWebSocketChunks(largeRequestChunks), forwardedRequest),
		"the large request stream must be forwarded byte-for-byte after re-chunking")
	require.Equal(t, pluginCallsAfterWebSocket, tokenLoadScorerSampleCount(t),
		"WebSocket data frames must not reschedule the session")
	h.ExpectMetrics(map[string]string{
		"llm_d_epp_inflight_requests": inFlightMetric(h.Namespace, 1),
		"llm_d_epp_inflight_tokens":   inFlightTokenMetric(h.Namespace),
	})

	largeResponseChunks := splitWebSocketFrame(websocketTextFrame(largePayload, false), 64<<10)
	responseRequests := websocketResponseRequests(largeResponseChunks...)
	expectedLargeResponseReplies := expectedWebSocketResponseReplies(largeResponseChunks)
	responses, err = streamWebSocketChunks(t, websocketClient, responseRequests, expectedLargeResponseReplies)
	require.NoError(t, err)
	require.Len(t, responses, expectedLargeResponseReplies)
	require.NotNil(t, responses[0].GetResponseHeaders())
	forwardedResponse := make([]byte, 0, len(largeResponseChunks[0])*len(largeResponseChunks))
	for _, response := range responses {
		forwardedResponse = append(forwardedResponse,
			response.GetResponseBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody()...)
	}
	wantResponse := make([]byte, 0, len(forwardedResponse))
	for _, chunk := range largeResponseChunks {
		wantResponse = append(wantResponse, chunk...)
	}
	require.Equal(t, len(wantResponse), len(forwardedResponse),
		"the large response stream must preserve its length while the session remains open")
	require.True(t, bytes.Equal(wantResponse, forwardedResponse),
		"large response mismatch: got %d bytes, want %d bytes, first difference at byte %d",
		len(forwardedResponse), len(wantResponse), firstDifference(wantResponse, forwardedResponse))
	h.ExpectMetrics(map[string]string{
		"llm_d_epp_inflight_requests": inFlightMetric(h.Namespace, 1),
		"llm_d_epp_inflight_tokens":   inFlightTokenMetric(h.Namespace),
	})

	closeResponses, err := streamWebSocketRequestsUntilClose(t, websocketClient,
		[]*extProcPb.ProcessingRequest{websocketResponseBody(closeFrame)})
	require.NoError(t, err)
	for _, response := range closeResponses {
		forwardedResponse = append(forwardedResponse,
			response.GetResponseBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody()...)
	}
	wantResponse = append(wantResponse, closeFrame...)
	require.Equal(t, wantResponse, forwardedResponse, "the WebSocket close frame must be forwarded")

	h.ExpectMetrics(map[string]string{
		"llm_d_epp_inflight_requests": inFlightMetric(h.Namespace, 0),
		"llm_d_epp_inflight_tokens":   inFlightTokenMetric(h.Namespace),
		"llm_d_epp_request_running":   runningRequestMetric(0),
		"llm_d_epp_request_total": eppharness.CleanMetric(fmt.Sprintf(`
# HELP llm_d_epp_request_total [ALPHA] Total number of processed requests.
# TYPE llm_d_epp_request_total counter
llm_d_epp_request_total{api_surface="unknown",fairness_id="default-flow",model_name=%q,priority="0",target_model_name=%q} 2
`, modelMyModelTarget, modelMyModelTarget)),
	})
}

const websocketSchedulerConfig = `
apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
- type: openai-parser
- type: token-producer
  parameters:
    backend: estimate
- type: mock-metrics-source
- type: core-metrics-extractor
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
dataLayer:
  injectDefaults: false
  sources:
  - pluginRef: mock-metrics-source
`

func TestWebSocketRealtimeRequestShapes(t *testing.T) {
	h := eppharness.NewTestHarness(
		t.Context(),
		t,
		eppharness.WithStandardMode(),
		eppharness.WithConfigText(websocketSchedulerConfig),
	).WithBaseResources()
	pods := []eppharness.PodState{eppharness.P(0, 0, 0.1, modelMyModelTarget)}
	h.WithPods(pods).WaitForSync(len(pods), modelMyModel).WaitForMetricsDelivery()

	audioPayload := make([]byte, 128<<10)
	for i := range audioPayload {
		audioPayload[i] = byte(i)
	}
	tests := []struct {
		name         string
		clientFrames [][]byte
		serverFrames [][]byte
	}{
		{
			name: "omni_realtime_json_events",
			clientFrames: [][]byte{
				websocketTextFrame([]byte(`{"type":"session.update","session":{"voice":"alloy"}}`), true),
				websocketTextFrame([]byte(`{"type":"input_audio_buffer.append","audio":"base64-audio"}`), true),
				websocketTextFrame([]byte(`{"type":"response.create","response":{"modalities":["text"]}}`), true),
			},
			serverFrames: [][]byte{
				websocketTextFrame([]byte(`{"type":"session.updated"}`), false),
				websocketTextFrame([]byte(`{"type":"input_audio_buffer.committed"}`), false),
				websocketTextFrame([]byte(`{"type":"response.created"}`), false),
			},
		},
		{
			name: "binary_audio",
			clientFrames: [][]byte{
				websocketFrame(true, 0x2, audioPayload, true),
			},
			serverFrames: [][]byte{
				websocketFrame(true, 0x2, audioPayload, false),
			},
		},
		{
			name: "fragmented_text_with_control_frame",
			clientFrames: [][]byte{
				websocketFrame(false, 0x1, []byte(`{"type":"response.create"`), true),
				websocketFrame(true, 0x9, []byte("keepalive"), true),
				websocketFrame(true, 0x0, []byte(`,"response":{"modalities":["text"]}}`), true),
			},
			serverFrames: [][]byte{
				websocketFrame(false, 0x1, []byte(`{"type":"response.delta"`), false),
				websocketFrame(true, 0xA, []byte("keepalive"), false),
				websocketFrame(true, 0x0, []byte(`,"delta":"hello"}`), false),
			},
		},
		{
			name: "invalid_json_and_empty_text",
			clientFrames: [][]byte{
				websocketTextFrame([]byte(`not-json`), true),
				websocketTextFrame(nil, true),
			},
			serverFrames: [][]byte{
				websocketTextFrame([]byte(`also-not-json`), false),
				websocketTextFrame(nil, false),
			},
		},
		{
			name: "interleaved_text_and_binary",
			clientFrames: [][]byte{
				websocketTextFrame([]byte(`{"type":"input_audio_buffer.append"}`), true),
				websocketFrame(true, 0x2, []byte{0x00, 0x01, 0x02, 0x03}, true),
				websocketTextFrame([]byte(`{"type":"response.create"}`), true),
			},
			serverFrames: [][]byte{
				websocketTextFrame([]byte(`{"type":"response.text.delta","delta":"hi"}`), false),
				websocketFrame(true, 0x2, []byte{0xff, 0xfe, 0xfd}, false),
			},
		},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			scorerCallsBefore := tokenLoadScorerSampleCount(t)
			requestChunks := splitWebSocketFrames(tc.clientFrames, 64<<10)
			upgradeHeaders := map[string]string{
				reqcommon.RequestIDHeaderKey: fmt.Sprintf("websocket-shape-%d", i),
				metadata.ModelNameRewriteKey: modelMyModelTarget,
			}
			client, err := extProcPb.NewExternalProcessorClient(h.GRPCConn()).Process(t.Context())
			require.NoError(t, err)

			expectedRequestReplies := expectedWebSocketBodyReplies(requestChunks)
			responses, err := fwkepp.StreamedRequest(
				t, client, websocketUpgradeRequests(upgradeHeaders, requestChunks...), 1+expectedRequestReplies)
			require.NoError(t, err)
			require.Len(t, responses, 1+expectedRequestReplies)
			forwardedRequest := flattenWebSocketRequestBodyResponses(responses[1:])
			for _, response := range responses[1:] {
				require.LessOrEqual(t,
					len(response.GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody()),
					envoy.BodyByteLimit, "client frame forwarding must respect Envoy's streamed-chunk limit")
			}
			require.True(t, bytes.Equal(joinWebSocketChunks(requestChunks), forwardedRequest),
				"client frames must be forwarded byte-for-byte after re-chunking")

			require.Equal(t, scorerCallsBefore+1, tokenLoadScorerSampleCount(t),
				"the WebSocket handshake must invoke the scheduler once")
			scorerCallsAfterClientFrames := tokenLoadScorerSampleCount(t)
			expectInFlightMetrics(t, h, "llm_d_epp_inflight_requests",
				map[string]int{"pod-0-rank-0": 1})
			expectInFlightMetrics(t, h, "llm_d_epp_inflight_tokens",
				map[string]int{"pod-0-rank-0": 0})

			responseChunks := splitWebSocketFrames(tc.serverFrames, 64<<10)
			responseRequests := websocketResponseRequests(responseChunks...)
			expectedResponses := expectedWebSocketResponseReplies(responseChunks)
			responses, err = streamWebSocketChunks(t, client, responseRequests, expectedResponses)
			require.NoError(t, err)
			require.Len(t, responses, expectedResponses)
			forwardedResponse := flattenWebSocketResponses(responses)
			wantResponse := joinWebSocketChunks(responseChunks)
			require.True(t, bytes.Equal(wantResponse, forwardedResponse),
				"server frame mismatch: got %d bytes, want %d bytes, first difference at byte %d",
				len(forwardedResponse), len(wantResponse), firstDifference(wantResponse, forwardedResponse))

			require.Equal(t, scorerCallsAfterClientFrames, tokenLoadScorerSampleCount(t),
				"server data frames must not reschedule the session")
			closeResponses, err := streamWebSocketRequestsUntilClose(t, client,
				[]*extProcPb.ProcessingRequest{websocketResponseBody(websocketCloseFrame())})
			require.NoError(t, err)
			require.NotEmpty(t, closeResponses)
			forwardedResponse = append(forwardedResponse, flattenWebSocketResponses(closeResponses)...)
			wantResponse = append(wantResponse, websocketCloseFrame()...)
			require.True(t, bytes.Equal(wantResponse, forwardedResponse),
				"server close frame mismatch: got %d bytes, want %d bytes",
				len(forwardedResponse), len(wantResponse))

			expectInFlightMetrics(t, h, "llm_d_epp_inflight_requests",
				map[string]int{"pod-0-rank-0": 0})
			expectInFlightMetrics(t, h, "llm_d_epp_inflight_tokens",
				map[string]int{"pod-0-rank-0": 0})
			h.ExpectMetrics(map[string]string{
				"llm_d_epp_request_running": runningRequestMetric(0),
			})
		})
	}
}

func TestWebSocketConcurrentInFlightAccounting(t *testing.T) {
	h := eppharness.NewTestHarness(
		t.Context(),
		t,
		eppharness.WithStandardMode(),
		eppharness.WithConfigText(websocketSchedulerConfig),
	).WithBaseResources()
	pods := []eppharness.PodState{eppharness.P(0, 0, 0.1, modelMyModelTarget)}
	h.WithPods(pods).WaitForSync(len(pods), modelMyModel).WaitForMetricsDelivery()

	const sessions = 3
	scorerCallsBefore := tokenLoadScorerSampleCount(t)
	clients := make([]extProcPb.ExternalProcessor_ProcessClient, 0, sessions)
	for i := range sessions {
		frame := websocketTextFrame([]byte(fmt.Sprintf("session-%d", i)), true)
		upgradeHeaders := map[string]string{
			reqcommon.RequestIDHeaderKey: fmt.Sprintf("websocket-concurrent-%d", i),
			metadata.ModelNameRewriteKey: modelMyModelTarget,
		}
		client, err := extProcPb.NewExternalProcessorClient(h.GRPCConn()).Process(t.Context())
		require.NoError(t, err)
		responses, err := fwkepp.StreamedRequest(
			t, client, websocketUpgradeRequests(upgradeHeaders, frame), 2)
		require.NoError(t, err)
		require.Len(t, responses, 2)
		require.Equal(t, frame,
			responses[1].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody())
		clients = append(clients, client)
	}

	require.Equal(t, scorerCallsBefore+sessions, tokenLoadScorerSampleCount(t),
		"each WebSocket handshake must invoke the scheduler once")
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_requests",
		map[string]int{"pod-0-rank-0": sessions})
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_tokens",
		map[string]int{"pod-0-rank-0": 0})
	h.ExpectMetrics(map[string]string{
		"llm_d_epp_request_running": runningRequestMetric(sessions),
	})

	scorerCallsAfterHandshakes := tokenLoadScorerSampleCount(t)
	for i, client := range clients {
		frame := websocketFrame(true, 0x2, []byte{byte(i), 0x01, 0x02}, true)
		responses, err := streamWebSocketChunks(t, client,
			[]*extProcPb.ProcessingRequest{websocketRequestBody(frame)}, 1)
		require.NoError(t, err)
		require.Len(t, responses, 1)
		require.Equal(t, frame,
			responses[0].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody())
	}
	require.Equal(t, scorerCallsAfterHandshakes, tokenLoadScorerSampleCount(t),
		"data frames on concurrent WebSocket sessions must not reschedule")
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_requests",
		map[string]int{"pod-0-rank-0": sessions})
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_tokens",
		map[string]int{"pod-0-rank-0": 0})
	h.ExpectMetrics(map[string]string{
		"llm_d_epp_request_running": runningRequestMetric(sessions),
	})

	_, err := streamWebSocketRequestsUntilClose(t, clients[1],
		[]*extProcPb.ProcessingRequest{websocketResponseBody(websocketCloseFrame())})
	require.NoError(t, err)
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_requests",
		map[string]int{"pod-0-rank-0": sessions - 1})
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_tokens",
		map[string]int{"pod-0-rank-0": 0})
	h.ExpectMetrics(map[string]string{
		"llm_d_epp_request_running": runningRequestMetric(sessions - 1),
	})

	for _, client := range []extProcPb.ExternalProcessor_ProcessClient{clients[0], clients[2]} {
		_, err = streamWebSocketRequestsUntilClose(t, client,
			[]*extProcPb.ProcessingRequest{websocketResponseBody(websocketCloseFrame())})
		require.NoError(t, err)
	}
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_requests",
		map[string]int{"pod-0-rank-0": 0})
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_tokens",
		map[string]int{"pod-0-rank-0": 0})
	h.ExpectMetrics(map[string]string{
		"llm_d_epp_request_running": runningRequestMetric(0),
	})
}

func TestWebSocketFullDuplexInterleaving(t *testing.T) {
	h := eppharness.NewTestHarness(
		t.Context(),
		t,
		eppharness.WithStandardMode(),
		eppharness.WithConfigText(websocketSchedulerConfig),
	).WithBaseResources()
	pods := []eppharness.PodState{eppharness.P(0, 0, 0.1, modelMyModelTarget)}
	h.WithPods(pods).WaitForSync(len(pods), modelMyModel).WaitForMetricsDelivery()

	clientFrame1 := websocketTextFrame([]byte(`{"type":"input_audio_buffer.append"}`), true)
	serverFrame1 := websocketTextFrame([]byte(`{"type":"input_audio_buffer.committed"}`), false)
	clientFrame2 := websocketFrame(true, 0x2, []byte{0x00, 0x01, 0x02}, true)
	serverClose := websocketCloseFrame()
	scorerCallsBefore := tokenLoadScorerSampleCount(t)

	client, err := extProcPb.NewExternalProcessorClient(h.GRPCConn()).Process(t.Context())
	require.NoError(t, err)
	requests := websocketUpgradeRequests(map[string]string{
		reqcommon.RequestIDHeaderKey: "websocket-full-duplex",
		metadata.ModelNameRewriteKey: modelMyModelTarget,
	}, clientFrame1)
	requests = append(requests,
		&extProcPb.ProcessingRequest{Request: &extProcPb.ProcessingRequest_ResponseHeaders{
			ResponseHeaders: &extProcPb.HttpHeaders{Headers: &configPb.HeaderMap{Headers: []*configPb.HeaderValue{
				{Key: ":status", RawValue: []byte("101")},
			}}},
		}},
		websocketResponseBody(serverFrame1),
		websocketRequestBody(clientFrame2),
		websocketResponseBody(serverClose),
	)

	responses, err := fwkepp.StreamedRequest(t, client, requests, 6)
	require.NoError(t, err)
	require.Len(t, responses, 6)
	require.NotNil(t, responses[0].GetRequestHeaders())
	require.Equal(t, clientFrame1,
		responses[1].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody())
	require.NotNil(t, responses[2].GetResponseHeaders())
	require.Equal(t, serverFrame1,
		responses[3].GetResponseBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody())
	require.Equal(t, clientFrame2,
		responses[4].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody())
	require.Equal(t, serverClose,
		responses[5].GetResponseBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody())

	require.Equal(t, scorerCallsBefore+1, tokenLoadScorerSampleCount(t),
		"interleaved frames must not reschedule the WebSocket session")
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_requests",
		map[string]int{"pod-0-rank-0": 0})
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_tokens",
		map[string]int{"pod-0-rank-0": 0})
	expectRunningRequests(t, 0)
}

func TestWebSocketHandshakeUsesTokenLoadScorer(t *testing.T) {
	h := eppharness.NewTestHarness(
		t.Context(),
		t,
		eppharness.WithStandardMode(),
		eppharness.WithConfigText(websocketSchedulerConfig),
	).WithBaseResources()
	pods := []eppharness.PodState{
		eppharness.P(0, 0, 0.1, modelMyModelTarget),
		eppharness.P(1, 0, 0.1, modelMyModelTarget),
	}
	h.WithPods(pods).WaitForSync(len(pods), modelMyModel).WaitForMetricsDelivery()

	prompt := strings.Repeat("a", 1024)
	normalRequestBody := fmt.Sprintf(
		`{"model":%q,"prompt":%q,"stream":true}`, modelMyModel, prompt)
	normalRequests := fwkepp.ReqRaw(map[string]string{
		":path":                      "/v1/completions",
		metadata.ObjectiveKey:        modelMyModel,
		metadata.ModelNameRewriteKey: modelMyModelTarget,
		reqcommon.RequestIDHeaderKey: "websocket-load-normal",
	}, normalRequestBody)
	normalClient, err := extProcPb.NewExternalProcessorClient(h.GRPCConn()).Process(t.Context())
	require.NoError(t, err)
	normalResponses, err := fwkepp.StreamedRequest(t, normalClient, normalRequests, 2)
	require.NoError(t, err)
	require.Len(t, normalResponses, 2)
	normalEndpoint := headerValue(
		normalResponses[0].GetRequestHeaders().GetResponse().GetHeaderMutation().GetSetHeaders(),
		metadata.DestinationEndpointKey)
	require.NotEmpty(t, normalEndpoint, "normal request must select an endpoint")
	loadedPod, unloadedPod := "pod-0-rank-0", "pod-1-rank-0"
	if normalEndpoint == "192.168.1.2:8000" {
		loadedPod, unloadedPod = unloadedPod, loadedPod
	} else {
		require.Equal(t, "192.168.1.1:8000", normalEndpoint,
			"normal request must select one of the two configured endpoints")
	}

	const normalPromptTokens = 256
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_requests",
		map[string]int{loadedPod: 1, unloadedPod: 0})
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_tokens",
		map[string]int{loadedPod: normalPromptTokens, unloadedPod: 0})

	scorerCallsBefore := tokenLoadScorerSampleCount(t)
	handshakeFrame := websocketTextFrame([]byte(`{"type":"response.create"}`), true)
	websocketClient, err := extProcPb.NewExternalProcessorClient(h.GRPCConn()).Process(t.Context())
	require.NoError(t, err)
	websocketResponses, err := fwkepp.StreamedRequest(t, websocketClient, websocketUpgradeRequests(map[string]string{
		reqcommon.RequestIDHeaderKey: "websocket-load-session",
		metadata.ModelNameRewriteKey: modelMyModelTarget,
	}, handshakeFrame), 2)
	require.NoError(t, err)
	require.Len(t, websocketResponses, 2)
	websocketEndpoint := headerValue(
		websocketResponses[0].GetRequestHeaders().GetResponse().GetHeaderMutation().GetSetHeaders(),
		metadata.DestinationEndpointKey)
	expectedWebsocketEndpoint := "192.168.1.1:8000"
	if unloadedPod == "pod-1-rank-0" {
		expectedWebsocketEndpoint = "192.168.1.2:8000"
	}
	require.Equal(t, expectedWebsocketEndpoint, websocketEndpoint,
		"WebSocket handshake must avoid the endpoint carrying normal-request token load")
	require.Equal(t, handshakeFrame,
		websocketResponses[1].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody())
	require.Equal(t, scorerCallsBefore+1, tokenLoadScorerSampleCount(t))

	expectInFlightMetrics(t, h, "llm_d_epp_inflight_requests",
		map[string]int{loadedPod: 1, unloadedPod: 1})
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_tokens",
		map[string]int{loadedPod: normalPromptTokens, unloadedPod: 0})
	expectRunningRequests(t, 2)

	dataFrame := websocketFrame(true, 0x2, []byte("audio"), true)
	dataResponses, err := streamWebSocketChunks(t, websocketClient,
		[]*extProcPb.ProcessingRequest{websocketRequestBody(dataFrame)}, 1)
	require.NoError(t, err)
	require.Len(t, dataResponses, 1)
	require.Equal(t, dataFrame,
		dataResponses[0].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody())
	require.Equal(t, scorerCallsBefore+1, tokenLoadScorerSampleCount(t),
		"WebSocket data frames must not change scheduler input")

	_, err = streamWebSocketRequestsUntilClose(t, websocketClient,
		[]*extProcPb.ProcessingRequest{websocketResponseBody(websocketCloseFrame())})
	require.NoError(t, err)
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_requests",
		map[string]int{loadedPod: 1, unloadedPod: 0})
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_tokens",
		map[string]int{loadedPod: normalPromptTokens, unloadedPod: 0})
	expectRunningRequests(t, 1)

	require.NoError(t, normalClient.CloseSend())
	_, err = streamWebSocketRequestsUntilClose(t, normalClient, nil)
	require.NoError(t, err)
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_requests",
		map[string]int{loadedPod: 0, unloadedPod: 0})
	expectInFlightMetrics(t, h, "llm_d_epp_inflight_tokens",
		map[string]int{loadedPod: 0, unloadedPod: 0})
	expectRunningRequests(t, 0)
}

func streamWebSocketRequestsUntilClose(
	t *testing.T,
	client extProcPb.ExternalProcessor_ProcessClient,
	requests []*extProcPb.ProcessingRequest,
) ([]*extProcPb.ProcessingResponse, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	type recvResult struct {
		responses []*extProcPb.ProcessingResponse
		err       error
	}
	recvCh := make(chan recvResult, 1)
	go func() {
		responses := make([]*extProcPb.ProcessingResponse, 0)
		for {
			response, err := client.Recv()
			if err != nil {
				recvCh <- recvResult{responses: responses, err: err}
				return
			}
			responses = append(responses, response)
		}
	}()

	sendCh := make(chan error, 1)
	go func() {
		for _, request := range requests {
			if err := client.Send(request); err != nil {
				sendCh <- err
				return
			}
		}
		sendCh <- nil
	}()

	var responses []*extProcPb.ProcessingResponse
	var recvErr error
	recvFinished := false
	sendFinished := false
	for !recvFinished || !sendFinished {
		select {
		case result := <-recvCh:
			responses = result.responses
			recvErr = result.err
			recvFinished = true
			recvCh = nil
		case err := <-sendCh:
			if err != nil {
				return nil, err
			}
			sendFinished = true
			sendCh = nil
		case <-ctx.Done():
			return nil, fmt.Errorf("WebSocket stream did not close after %d responses", len(responses))
		}
	}
	if recvErr != nil && !errors.Is(recvErr, io.EOF) {
		return nil, recvErr
	}
	return responses, nil
}

func streamWebSocketChunks(
	t *testing.T,
	client extProcPb.ExternalProcessor_ProcessClient,
	requests []*extProcPb.ProcessingRequest,
	expectedResponses int,
) ([]*extProcPb.ProcessingResponse, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	type recvResult struct {
		response *extProcPb.ProcessingResponse
		err      error
	}
	recvCh := make(chan recvResult, 1)
	go func() {
		for range expectedResponses {
			response, err := client.Recv()
			select {
			case recvCh <- recvResult{response: response, err: err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	sendCh := make(chan error, 1)
	go func() {
		for _, request := range requests {
			if err := client.Send(request); err != nil {
				sendCh <- err
				return
			}
		}
		sendCh <- nil
	}()

	responses := make([]*extProcPb.ProcessingResponse, 0, expectedResponses)
	for {
		select {
		case result := <-recvCh:
			if result.err != nil {
				return nil, result.err
			}
			responses = append(responses, result.response)
			if len(responses) == expectedResponses {
				return responses, nil
			}
		case err := <-sendCh:
			if err != nil {
				return nil, err
			}
			sendCh = nil
		case <-ctx.Done():
			return nil, fmt.Errorf("received %d of %d WebSocket responses", len(responses), expectedResponses)
		}
	}
}

func tokenLoadScorerSampleCount(t *testing.T) uint64 {
	t.Helper()

	families, err := crmetrics.Registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "llm_d_epp_plugin_duration_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := make(map[string]string, len(metric.GetLabel()))
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["plugin_type"] == tokenload.TokenLoadScorerType &&
				labels["plugin_name"] == tokenload.TokenLoadScorerType {
				return metric.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0
}

func websocketUpgradeRequests(extraHeaders map[string]string, requestFrame ...[]byte) []*extProcPb.ProcessingRequest {
	headers := map[string]string{
		":method":                    http.MethodGet,
		":path":                      "/v1/realtime",
		reqcommon.RequestIDHeaderKey: "test-request-id",
		"connection":                 "Upgrade",
		"upgrade":                    "websocket",
	}
	for key, value := range extraHeaders {
		headers[key] = value
	}
	requests := fwkepp.ReqRaw(headers)
	for _, frame := range requestFrame {
		requests = append(requests, &extProcPb.ProcessingRequest{
			Request: &extProcPb.ProcessingRequest_RequestBody{
				RequestBody: &extProcPb.HttpBody{Body: frame},
			},
		})
	}
	return requests
}

func websocketResponseRequests(chunks ...[]byte) []*extProcPb.ProcessingRequest {
	requests := ReqResponseOnly(map[string]string{":status": "101"}, string(chunks[0]))
	requests[len(requests)-1].GetResponseBody().EndOfStream = false
	for _, chunk := range chunks[1:] {
		requests = append(requests, websocketResponseBody(chunk))
	}
	return requests
}

func websocketRequestBody(body []byte) *extProcPb.ProcessingRequest {
	return &extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_RequestBody{
			RequestBody: &extProcPb.HttpBody{Body: body},
		},
	}
}

func websocketResponseBody(body []byte) *extProcPb.ProcessingRequest {
	return &extProcPb.ProcessingRequest{
		Request: &extProcPb.ProcessingRequest_ResponseBody{
			ResponseBody: &extProcPb.HttpBody{Body: body},
		},
	}
}

func expectedWebSocketResponseReplies(chunks [][]byte) int {
	return 1 + expectedWebSocketBodyReplies(chunks)
}

func expectedWebSocketBodyReplies(chunks [][]byte) int {
	replies := 0
	for _, chunk := range chunks {
		if len(chunk) == 0 {
			replies++
			continue
		}
		replies += (len(chunk) + envoy.BodyByteLimit - 1) / envoy.BodyByteLimit
	}
	return replies
}

func flattenWebSocketRequestBodyResponses(responses []*extProcPb.ProcessingResponse) []byte {
	var forwarded []byte
	for _, response := range responses {
		forwarded = append(forwarded,
			response.GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody()...)
	}
	return forwarded
}

func websocketCloseFrame() []byte {
	return []byte{0x88, 0x02, 0x03, 0xe8}
}

func websocketFrame(fin bool, opcode byte, payload []byte, masked bool) []byte {
	length := len(payload)
	headerLen := 2
	switch {
	case length < 126:
	case length <= 0xffff:
		headerLen += 2
	default:
		headerLen += 8
	}
	if masked {
		headerLen += 4
	}

	frame := make([]byte, headerLen, headerLen+length)
	frame[0] = opcode
	if fin {
		frame[0] |= 0x80
	}
	if masked {
		frame[1] = 0x80
	} else {
		frame[1] = 0
	}
	switch {
	case length < 126:
		frame[1] |= byte(length)
	case length <= 0xffff:
		frame[1] |= 126
		binary.BigEndian.PutUint16(frame[2:], uint16(length))
	default:
		frame[1] |= 127
		binary.BigEndian.PutUint64(frame[2:], uint64(length))
	}
	if masked {
		copy(frame[headerLen-4:], []byte{0x11, 0x22, 0x33, 0x44})
	}
	frame = append(frame, payload...)
	if masked {
		for i := headerLen; i < len(frame); i++ {
			frame[i] ^= frame[(i-headerLen)%4+headerLen-4]
		}
	}
	return frame
}

func websocketTextFrame(payload []byte, masked bool) []byte {
	return websocketFrame(true, 0x1, payload, masked)
}

func splitWebSocketFrame(frame []byte, chunkSize int) [][]byte {
	chunks := make([][]byte, 0, (len(frame)+chunkSize-1)/chunkSize)
	for len(frame) > chunkSize {
		chunks = append(chunks, frame[:chunkSize])
		frame = frame[chunkSize:]
	}
	return append(chunks, frame)
}

func splitWebSocketFrames(frames [][]byte, chunkSize int) [][]byte {
	chunks := make([][]byte, 0, len(frames))
	for _, frame := range frames {
		chunks = append(chunks, splitWebSocketFrame(frame, chunkSize)...)
	}
	return chunks
}

func joinWebSocketChunks(chunks [][]byte) []byte {
	var joined []byte
	for _, chunk := range chunks {
		joined = append(joined, chunk...)
	}
	return joined
}

func flattenWebSocketResponses(responses []*extProcPb.ProcessingResponse) []byte {
	var forwarded []byte
	for _, response := range responses {
		forwarded = append(forwarded,
			response.GetResponseBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody()...)
	}
	return forwarded
}

func firstDifference(want, got []byte) int {
	for i := range want {
		if i >= len(got) || want[i] != got[i] {
			return i
		}
	}
	return len(want)
}

func expectWebSocketRoute(endpoint string, requestFrame, closeFrame []byte) []*extProcPb.ProcessingResponse {
	responses := fwkepp.NewRequestHeaderResponse(
		endpoint,
		&configPb.HeaderValueOption{Header: &configPb.HeaderValue{
			Key:      ":method",
			RawValue: []byte(http.MethodGet),
		}},
		&configPb.HeaderValueOption{Header: &configPb.HeaderValue{
			Key:      ":path",
			RawValue: []byte("/v1/realtime"),
		}},
		&configPb.HeaderValueOption{Header: &configPb.HeaderValue{
			Key:      reqcommon.RequestIDHeaderKey,
			RawValue: []byte("test-request-id"),
		}},
	)
	responses = append(responses, &extProcPb.ProcessingResponse{
		Response: &extProcPb.ProcessingResponse_RequestBody{
			RequestBody: &extProcPb.BodyResponse{
				Response: &extProcPb.CommonResponse{
					BodyMutation: &extProcPb.BodyMutation{
						Mutation: &extProcPb.BodyMutation_StreamedResponse{
							StreamedResponse: &extProcPb.StreamedBodyResponse{Body: requestFrame},
						},
					},
				},
			},
		},
	})
	responses = append(responses, fwkepp.NewResponseHeaders(
		&configPb.HeaderValueOption{Header: &configPb.HeaderValue{
			Key:      "x-went-into-resp-headers",
			RawValue: []byte("true"),
		}},
		&configPb.HeaderValueOption{Header: &configPb.HeaderValue{
			Key:      ":status",
			RawValue: []byte("101"),
		}},
	))
	return append(responses, fwkepp.NewResponseStreamChunk(string(closeFrame), false))
}

func inFlightMetric(namespace string, value int) string {
	return eppharness.CleanMetric(fmt.Sprintf(`
# HELP llm_d_epp_inflight_requests [ALPHA] Current number of in-flight requests per endpoint, as tracked by the in-flight load producer.
# TYPE llm_d_epp_inflight_requests gauge
llm_d_epp_inflight_requests{endpoint_name="pod-0-rank-0",fairness_id="default-flow",namespace=%q,priority="0",producer_name="inflight-load-producer"} %d
`, namespace, value))
}

func inFlightTokenMetric(namespace string) string {
	return eppharness.CleanMetric(fmt.Sprintf(`
# HELP llm_d_epp_inflight_tokens [ALPHA] Current number of in-flight tokens per endpoint (uncached prompt tokens, optionally plus estimated output), as tracked by the in-flight load producer.
# TYPE llm_d_epp_inflight_tokens gauge
llm_d_epp_inflight_tokens{endpoint_name="pod-0-rank-0",fairness_id="default-flow",namespace=%q,priority="0",producer_name="inflight-load-producer"} 0
`, namespace))
}

func expectInFlightMetrics(t *testing.T, h *eppharness.TestHarness, name string, want map[string]int) {
	t.Helper()

	got := func() (map[string]int, error) {
		families, err := crmetrics.Registry.Gather()
		if err != nil {
			return nil, err
		}
		values := make(map[string]int, len(want))
		for endpoint := range want {
			values[endpoint] = 0
		}
		for _, family := range families {
			if family.GetName() != name {
				continue
			}
			for _, metric := range family.GetMetric() {
				labels := make(map[string]string, len(metric.GetLabel()))
				for _, label := range metric.GetLabel() {
					labels[label.GetName()] = label.GetValue()
				}
				if labels["namespace"] != h.Namespace {
					continue
				}
				values[labels["endpoint_name"]] += int(metric.GetGauge().GetValue())
			}
		}
		return values, nil
	}

	assert.Eventually(t, func() bool {
		values, err := got()
		return err == nil && maps.Equal(want, values)
	}, 2*time.Second, 50*time.Millisecond, "timed out waiting for %s", name)
	values, err := got()
	require.NoError(t, err)
	require.Equal(t, want, values, "unexpected %s values", name)
}

func expectRunningRequests(t *testing.T, want int) {
	t.Helper()

	got := func() (int, error) {
		families, err := crmetrics.Registry.Gather()
		if err != nil {
			return 0, err
		}
		total := 0
		for _, family := range families {
			if family.GetName() != "llm_d_epp_request_running" {
				continue
			}
			for _, metric := range family.GetMetric() {
				labels := make(map[string]string, len(metric.GetLabel()))
				for _, label := range metric.GetLabel() {
					labels[label.GetName()] = label.GetValue()
				}
				if labels["target_model_name"] == modelMyModelTarget {
					total += int(metric.GetGauge().GetValue())
				}
			}
		}
		return total, nil
	}

	assert.Eventually(t, func() bool {
		value, err := got()
		return err == nil && value == want
	}, 2*time.Second, 50*time.Millisecond, "timed out waiting for running requests")
	value, err := got()
	require.NoError(t, err)
	require.Equal(t, want, value, "unexpected running requests")
}

func runningRequestMetric(value int) string {
	return eppharness.CleanMetric(fmt.Sprintf(`
# HELP llm_d_epp_request_running [ALPHA] Current number of active running requests.
# TYPE llm_d_epp_request_running gauge
llm_d_epp_request_running{api_surface="unknown",fairness_id="default-flow",model_name=%q,priority="0",target_model_name=%q} %d
`, modelMyModelTarget, modelMyModelTarget, value))
}

const imagesEditsBoundary = "imagesEditsBoundary"

// imagesEditsBody is a multipart /v1/images/edits request carrying form fields and a file part.
var imagesEditsBody = strings.Join([]string{
	"--" + imagesEditsBoundary,
	`Content-Disposition: form-data; name="model"`,
	"",
	modelMyModel,
	"--" + imagesEditsBoundary,
	`Content-Disposition: form-data; name="prompt"`,
	"",
	"make the sky blue",
	"--" + imagesEditsBoundary,
	`Content-Disposition: form-data; name="image"; filename="cat.png"`,
	"Content-Type: image/png",
	"",
	"raw-png-bytes",
	"--" + imagesEditsBoundary + "--",
	"",
}, "\r\n")

// expectImagesEditsRouteTo asserts the multipart request is routed to endpoint with its body
// forwarded unchanged: multipart payloads are raw bytes, so no model rewrite is applied.
func expectImagesEditsRouteTo(endpoint string) []*extProcPb.ProcessingResponse {
	return fwkepp.NewRequestBufferedResponse(
		endpoint,
		[]byte(imagesEditsBody),
		&configPb.HeaderValueOption{Header: &configPb.HeaderValue{
			Key: ":path", RawValue: []byte("/v1/images/edits"),
		}},
		&configPb.HeaderValueOption{Header: &configPb.HeaderValue{
			Key: "content-type", RawValue: []byte("multipart/form-data; boundary=" + imagesEditsBoundary),
		}},
		&configPb.HeaderValueOption{Header: &configPb.HeaderValue{
			Key: reqcommon.RequestIDHeaderKey, RawValue: []byte("test-request-id"),
		}},
	)
}

// removeW3CTraceContextHeaders rewrites traced responses into the untraced shape
// the shared expectations use, where EPP removes the trace headers instead of
// setting them.
func removeW3CTraceContextHeaders(responses []*extProcPb.ProcessingResponse) {
	for _, resp := range responses {
		if mutation := resp.GetRequestHeaders().GetResponse().GetHeaderMutation(); mutation != nil {
			for _, h := range mutation.GetSetHeaders() {
				if isW3CTraceContextHeader(h.GetHeader().GetKey()) {
					mutation.RemoveHeaders = append(mutation.RemoveHeaders, h.GetHeader().GetKey())
				}
			}
			mutation.SetHeaders = filterOutW3CTraceContextHeaders(mutation.GetSetHeaders())
		}
		if mutation := resp.GetResponseHeaders().GetResponse().GetHeaderMutation(); mutation != nil {
			mutation.SetHeaders = filterOutW3CTraceContextHeaders(mutation.GetSetHeaders())
		}
		if mutation := resp.GetImmediateResponse().GetHeaders(); mutation != nil {
			mutation.SetHeaders = filterOutW3CTraceContextHeaders(mutation.GetSetHeaders())
		}
	}
}

// asUntracedAttributionHandoff rewrites a sampled response's attribution handoff into
// the untraced shape the shared expectations use: removed rather than set. The
// handoff values are asserted in TestTraceContextDownstreamPropagation.
func asUntracedAttributionHandoff(resp *extProcPb.ProcessingResponse) {
	mutation := resp.GetRequestHeaders().GetResponse().GetHeaderMutation()
	if mutation == nil {
		return
	}
	kept := make([]*configPb.HeaderValueOption, 0, len(mutation.GetSetHeaders()))
	for _, h := range mutation.GetSetHeaders() {
		switch h.GetHeader().GetKey() {
		case tracing.FairnessIDHandoffHeader, tracing.FairnessSourceHandoffHeader:
		default:
			kept = append(kept, h)
		}
	}
	mutation.SetHeaders = kept
	mutation.RemoveHeaders = append(mutation.RemoveHeaders, tracing.FairnessIDHandoffHeader, tracing.FairnessSourceHandoffHeader)
}

func filterOutW3CTraceContextHeaders(headers []*configPb.HeaderValueOption) []*configPb.HeaderValueOption {
	if len(headers) == 0 {
		return headers
	}
	filtered := make([]*configPb.HeaderValueOption, 0, len(headers))
	for _, h := range headers {
		if isW3CTraceContextHeader(h.GetHeader().GetKey()) {
			continue
		}
		filtered = append(filtered, h)
	}
	return filtered
}

func isW3CTraceContextHeader(key string) bool {
	switch strings.ToLower(key) {
	case "traceparent", "tracestate", "baggage":
		return true
	default:
		return false
	}
}
