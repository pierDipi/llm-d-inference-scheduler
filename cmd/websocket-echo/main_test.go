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

package main

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"golang.org/x/net/websocket"
)

func TestWebSocketEcho(t *testing.T) {
	server := httptest.NewServer(newHandler())
	defer server.Close()

	ws, err := websocket.Dial(websocketURL(server), "", "http://test.example")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Close() }()

	message := []byte("hello realtime")
	if err := websocket.Message.Send(ws, message); err != nil {
		t.Fatal(err)
	}
	var received []byte
	if err := websocket.Message.Receive(ws, &received); err != nil {
		t.Fatal(err)
	}
	if string(received) != string(message) {
		t.Fatalf("echoed payload = %q, want %q", received, message)
	}
}

func TestWebSocketEchoLargeBinaryFrame(t *testing.T) {
	server := httptest.NewServer(newHandler())
	defer server.Close()

	ws, err := websocket.Dial(websocketURL(server), "", "http://test.example")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Close() }()

	message := make([]byte, 5<<20)
	for i := range message {
		message[i] = byte(i * 31)
	}
	if err := websocket.Message.Send(ws, message); err != nil {
		t.Fatal(err)
	}
	var received []byte
	if err := websocket.Message.Receive(ws, &received); err != nil {
		t.Fatal(err)
	}
	if len(received) != len(message) {
		t.Fatalf("echoed payload length = %d, want %d", len(received), len(message))
	}
	for i := range message {
		if received[i] != message[i] {
			t.Fatalf("echoed payload differs at byte %d: got %d, want %d", i, received[i], message[i])
		}
	}
}

func TestCompletionHandler(t *testing.T) {
	server := httptest.NewServer(newHandler())
	defer server.Close()

	response, err := server.Client().Post(server.URL+"/v1/completions", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", response.StatusCode)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if want := `"model":"food-review"`; !strings.Contains(string(body), want) {
		t.Fatalf("body = %q, want it to contain %q", body, want)
	}
}

func TestMetricsHandler(t *testing.T) {
	server := httptest.NewServer(newHandler())
	defer server.Close()

	response, err := server.Client().Get(server.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != 200 {
		t.Fatalf("status = %d, want 200", response.StatusCode)
	}
	if got := response.Header.Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("content type = %q, want %q", got, "text/plain; version=0.0.4; charset=utf-8")
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, metric := range []string{
		"vllm:num_requests_waiting",
		"vllm:num_requests_running",
		"vllm:kv_cache_usage_perc",
	} {
		if !strings.Contains(string(body), metric) {
			t.Fatalf("metrics body = %q, want it to contain %q", body, metric)
		}
	}
}

func websocketURL(server *httptest.Server) string {
	return "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/realtime"
}
