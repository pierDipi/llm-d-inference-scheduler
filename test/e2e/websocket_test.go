/*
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

package e2e

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"golang.org/x/net/websocket"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/llm-d/llm-d-router/pkg/epp/metadata"
	"github.com/llm-d/llm-d-router/test/e2e/utils/k8s"
	"github.com/llm-d/llm-d-router/test/e2e/utils/lifecycle"
	"github.com/llm-d/llm-d-router/test/e2e/utils/metrics"
	"github.com/llm-d/llm-d-router/test/e2e/utils/standalone"
	testutils "github.com/llm-d/llm-d-router/test/utils"
)

var _ = ginkgo.Describe("WebSocket ext_proc", ginkgo.Ordered, testWrapper(func() {
	ginkgo.It("forwards frames and keeps scheduler accounting", func() {
		createWebSocketEchoServer()
		standalone.Create(standaloneConfig(), websocketConfig, 1, 8000)

		namespace := getNamespace()
		metricsURL := fmt.Sprintf("http://localhost:%d/metrics", getMetricsPort())
		scorerCalls := func() int {
			return metrics.GetCounterMetric(metricsURL,
				"llm_d_epp_plugin_duration_seconds_count",
				`plugin_name="token-load-scorer",plugin_type="token-load-scorer"`)
		}
		inflightRequests := func() int {
			return metrics.GetCounterMetric(metricsURL,
				"llm_d_epp_inflight_requests",
				`producer_name="inflight-load-producer"`)
		}
		inflightTokens := func() int {
			return metrics.GetCounterMetric(metricsURL,
				"llm_d_epp_inflight_tokens",
				`producer_name="inflight-load-producer"`)
		}

		ginkgo.By("Checking an ordinary completion remains unchanged")
		scorerCallsBefore := scorerCalls()
		gomega.Expect(doWebSocketE2ECompletion()).Should(gomega.Equal("normal response"))
		gomega.Eventually(scorerCalls, readyTimeout, time.Second).
			Should(gomega.Equal(scorerCallsBefore + 1))
		gomega.Eventually(inflightRequests, readyTimeout, time.Second).Should(gomega.Equal(0))

		ginkgo.By("Checking the WebSocket handshake is scheduled once")
		scorerCallsBefore = scorerCalls()
		ws := dialWebSocketE2E()
		ginkgo.By("Checking WebSocket in-flight accounting in namespace " + namespace)
		gomega.Eventually(inflightRequests, readyTimeout, time.Second).Should(gomega.Equal(1))
		gomega.Eventually(inflightTokens, readyTimeout, time.Second).Should(gomega.Equal(0))
		gomega.Eventually(scorerCalls, readyTimeout, time.Second).
			Should(gomega.Equal(scorerCallsBefore + 1))

		ginkgo.By("Checking a small WebSocket frame is echoed")
		smallFrame := []byte("hello realtime")
		gomega.Expect(websocket.Message.Send(ws, smallFrame)).Should(gomega.Succeed())
		gomega.Expect(receiveWebSocketFrame(ws)).Should(gomega.Equal(smallFrame))
		gomega.Consistently(scorerCalls, time.Second, 100*time.Millisecond).
			Should(gomega.Equal(scorerCallsBefore + 1))
		gomega.Expect(inflightRequests()).Should(gomega.Equal(1))

		ginkgo.By("Checking a 5 MiB WebSocket frame is echoed")
		largeFrame := make([]byte, 5<<20)
		for i := range largeFrame {
			largeFrame[i] = byte(i * 31)
		}
		gomega.Expect(websocket.Message.Send(ws, largeFrame)).Should(gomega.Succeed())
		gomega.Expect(receiveWebSocketFrame(ws)).Should(gomega.Equal(largeFrame))
		gomega.Expect(scorerCalls()).Should(gomega.Equal(scorerCallsBefore + 1))
		gomega.Expect(inflightRequests()).Should(gomega.Equal(1))

		ginkgo.By("Checking close-frame accounting releases the session")
		gomega.Expect(ws.Close()).Should(gomega.Succeed())
		gomega.Eventually(inflightRequests, readyTimeout, time.Second).Should(gomega.Equal(0))
		gomega.Eventually(inflightTokens, readyTimeout, time.Second).Should(gomega.Equal(0))
		gomega.Expect(scorerCalls()).Should(gomega.Equal(scorerCallsBefore + 1))
	})
}))

func createWebSocketEchoServer() {
	deployment := &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "websocket-echo",
			Namespace: getNamespace(),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{
				"app":                poolName,
				"llm-d.ai/component": "websocket-echo",
			}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					"app":                poolName,
					"llm-d.ai/component": "websocket-echo",
					"llm-d.ai/role":      "decode",
				}},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: ptr.To(int64(1)),
					Containers: []corev1.Container{{
						Name:            "websocket-echo",
						Image:           eppImage,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Command:         []string{"/app/websocket-echo"},
						Args:            []string{"--listen-address=:8000"},
						Ports: []corev1.ContainerPort{{
							Name:          "http",
							ContainerPort: 8000,
							Protocol:      corev1.ProtocolTCP,
						}},
						ReadinessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
								Path: "/health", Port: intstr.FromInt32(8000),
							}},
							PeriodSeconds: 1,
						},
						LivenessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
								Path: "/health", Port: intstr.FromInt32(8000),
							}},
							PeriodSeconds: 1,
						},
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("10m"),
								corev1.ResourceMemory: resource.MustParse("16Mi"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceMemory: resource.MustParse("64Mi"),
							},
						},
					}},
				},
			},
		},
	}

	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(deployment)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	echoDeployment := &unstructured.Unstructured{Object: object}
	gomega.Expect(testutils.ApplyDeploymentOverrides(echoDeployment, fastDeploymentOverrides())).Should(gomega.Succeed())

	resources := &lifecycle.CaseResources{Client: testConfig.K8sClient}
	lifecycle.DeferCaseCleanup(testConfig, keepClusterOnFailure, resources, getNamespace(), nil)
	gomega.Expect(resources.Create(testConfig.Context, []*unstructured.Unstructured{echoDeployment})).
		Should(gomega.Succeed())
	k8s.PodsInDeploymentsReady(testConfig, getNamespace(), []string{"Deployment/websocket-echo"})
}

func doWebSocketE2ECompletion() string {
	request, err := http.NewRequest(http.MethodPost,
		fmt.Sprintf("http://localhost:%d/v1/completions", getPort()),
		strings.NewReader(`{"model":"food-review","prompt":"hello"}`))
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	defer func() { _ = response.Body.Close() }()
	gomega.Expect(response.StatusCode).Should(gomega.Equal(http.StatusOK))
	body, err := io.ReadAll(response.Body)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())

	var completion struct {
		Choices []struct {
			Text string `json:"text"`
		} `json:"choices"`
	}
	gomega.Expect(json.Unmarshal(body, &completion)).ShouldNot(gomega.HaveOccurred())
	gomega.Expect(completion.Choices).Should(gomega.HaveLen(1))
	return completion.Choices[0].Text
}

func dialWebSocketE2E() *websocket.Conn {
	config, err := websocket.NewConfig(
		fmt.Sprintf("ws://localhost:%d/v1/realtime", getPort()),
		"http://localhost",
	)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	config.Header.Set(metadata.ModelNameRewriteKey, simModelName)
	ws, err := websocket.DialConfig(config)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	return ws
}

func receiveWebSocketFrame(ws *websocket.Conn) []byte {
	var payload []byte
	gomega.Expect(websocket.Message.Receive(ws, &payload)).Should(gomega.Succeed())
	return payload
}
