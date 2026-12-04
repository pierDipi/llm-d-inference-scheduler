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

package handlers

import (
	"bytes"
	"testing"

	"github.com/llm-d/llm-d-router/pkg/common/envoy"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/metrics"
	"github.com/stretchr/testify/require"
)

func TestWebSocketCloseWatcher(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		chunks        [][]byte
		wantClosed    []bool
		wantFrames    []int
		wantCloseCode uint16
		wantHasCode   bool
	}{
		{
			name: "close after data in one chunk",
			chunks: [][]byte{
				append([]byte{0x81, 0x02, 'o', 'k'}, 0x88, 0x02, 0x03, 0xe8),
			},
			wantClosed:    []bool{true},
			wantFrames:    []int{2},
			wantCloseCode: 1000,
			wantHasCode:   true,
		},
		{
			name: "close split across chunks",
			chunks: [][]byte{
				{0x81, 0x02, 'o', 'k', 0x88},
				{0x02},
				{0x03, 0xe8},
			},
			wantClosed:    []bool{false, false, true},
			wantFrames:    []int{1, 0, 1},
			wantCloseCode: 1000,
			wantHasCode:   true,
		},
		{
			name: "masked extended-length data frame",
			chunks: [][]byte{
				{0x82, 0xfe, 0x00, 0x05, 1, 2, 3, 4, 'a'},
				{'b', 'c', 'd', 'e', 0x88, 0x00},
			},
			wantClosed:    []bool{false, true},
			wantFrames:    []int{0, 2},
			wantCloseCode: 0,
			wantHasCode:   false,
		},
		{
			name: "control frame between fragments",
			chunks: [][]byte{
				{0x01, 0x01, 'a', 0x89, 0x00},
				{0x80, 0x01, 'b', 0x88, 0x00},
			},
			wantClosed:    []bool{false, true},
			wantFrames:    []int{2, 2},
			wantCloseCode: 0,
			wantHasCode:   false,
		},
		{
			name: "masked close code",
			chunks: [][]byte{
				{0x88, 0x82, 0x11, 0x22, 0x33, 0x44, 0x12, 0xca},
			},
			wantClosed:    []bool{true},
			wantFrames:    []int{1},
			wantCloseCode: 1000,
			wantHasCode:   true,
		},
		{
			name: "masked 64-bit length data frame split across chunks",
			chunks: [][]byte{
				append([]byte{0x82, 0xff, 0, 0, 0, 0, 0, 0x50, 0, 0, 1, 2, 3, 4}, make([]byte, 1024)...),
				make([]byte, 5<<20-1024),
				{0x88, 0x02, 0x03, 0xe8},
			},
			wantClosed:    []bool{false, false, true},
			wantFrames:    []int{0, 1, 1},
			wantCloseCode: 1000,
			wantHasCode:   true,
		},
		{
			name: "unmasked 64-bit length data frame split across chunks",
			chunks: [][]byte{
				append([]byte{0x82, 0x7f, 0, 0, 0, 0, 0, 0x50, 0, 0}, make([]byte, 1024)...),
				make([]byte, 5<<20-1024),
				{0x88, 0x02, 0x03, 0xe8},
			},
			wantClosed:    []bool{false, false, true},
			wantFrames:    []int{0, 1, 1},
			wantCloseCode: 1000,
			wantHasCode:   true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var watcher websocketCloseWatcher
			got := make([]bool, 0, len(tc.chunks))
			frames := make([]int, 0, len(tc.chunks))
			closeCode := uint16(0)
			hasCloseCode := false
			for _, chunk := range tc.chunks {
				observation := watcher.observe(chunk)
				got = append(got, observation.closed)
				frames = append(frames, observation.frames)
				closeCode = observation.closeCode
				hasCloseCode = observation.hasCloseCode
			}
			require.Equal(t, tc.wantClosed, got)
			require.Equal(t, tc.wantFrames, frames)
			require.Equal(t, tc.wantCloseCode, closeCode)
			require.Equal(t, tc.wantHasCode, hasCloseCode)
		})
	}
}

func TestWebSocketRequestBodyResponsesRespectStreamedChunkLimit(t *testing.T) {
	t.Parallel()

	payload := bytes.Repeat([]byte{0x61}, envoy.BodyByteLimit+123)
	frame := append(
		[]byte{0x81, 0x7f, 0, 0, 0, 0, 0, byte(len(payload) >> 8), byte(len(payload))},
		payload...,
	)

	responses := websocketRequestBodyResponses(frame, false)

	require.Len(t, responses, 2)
	for i, response := range responses {
		body := response.GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody()
		require.LessOrEqual(t, len(body), envoy.BodyByteLimit, "response chunk %d exceeds Envoy's limit", i)
		require.False(t, response.GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetEndOfStream())
	}
	require.Equal(t, frame,
		append(append([]byte{}, responses[0].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody()...),
			responses[1].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetBody()...))

	responses = websocketRequestBodyResponses(frame, true)
	require.Len(t, responses, 2)
	require.False(t, responses[0].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetEndOfStream())
	require.True(t, responses[1].GetRequestBody().GetResponse().GetBodyMutation().GetStreamedResponse().GetEndOfStream())
}

func TestWebSocketCloseStatus(t *testing.T) {
	t.Parallel()

	normal := websocketCloseStatusFromObservation(metrics.WebSocketDirectionResponse, websocketObservation{
		closed:       true,
		closeCode:    1000,
		hasCloseCode: true,
	})
	require.Equal(t, fwkrh.TerminationCauseNatural, normal.cause)
	require.False(t, normal.error)
	require.Equal(t, "normal", websocketCloseCodeLabel(normal))

	protocolError := websocketCloseStatusFromObservation(metrics.WebSocketDirectionResponse, websocketObservation{
		closed:       true,
		closeCode:    1002,
		hasCloseCode: true,
	})
	require.Equal(t, fwkrh.TerminationCauseError, protocolError.cause)
	require.True(t, protocolError.error)
	require.Equal(t, "protocol_error", websocketCloseCodeLabel(protocolError))

	withoutFrame := websocketCloseStatusWithoutFrame(metrics.WebSocketDirectionResponse, fwkrh.TerminationCauseError)
	require.Equal(t, "none", websocketCloseCodeLabel(withoutFrame))
}
