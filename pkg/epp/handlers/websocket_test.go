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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWebSocketCloseWatcher(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		chunks     [][]byte
		wantClosed []bool
	}{
		{
			name: "close after data in one chunk",
			chunks: [][]byte{
				append([]byte{0x81, 0x02, 'o', 'k'}, 0x88, 0x02, 0x03, 0xe8),
			},
			wantClosed: []bool{true},
		},
		{
			name: "close split across chunks",
			chunks: [][]byte{
				{0x81, 0x02, 'o', 'k', 0x88},
				{0x02},
				{0x03, 0xe8},
			},
			wantClosed: []bool{false, false, true},
		},
		{
			name: "masked extended-length data frame",
			chunks: [][]byte{
				{0x82, 0xfe, 0x00, 0x05, 1, 2, 3, 4, 'a'},
				{'b', 'c', 'd', 'e', 0x88, 0x00},
			},
			wantClosed: []bool{false, true},
		},
		{
			name: "control frame between fragments",
			chunks: [][]byte{
				{0x01, 0x01, 'a', 0x89, 0x00},
				{0x80, 0x01, 'b', 0x88, 0x00},
			},
			wantClosed: []bool{false, true},
		},
		{
			name: "masked 64-bit length data frame split across chunks",
			chunks: [][]byte{
				append([]byte{0x82, 0xff, 0, 0, 0, 0, 0, 0x50, 0, 0, 1, 2, 3, 4}, make([]byte, 1024)...),
				make([]byte, 5<<20-1024),
			},
			wantClosed: []bool{false, false},
		},
		{
			name: "unmasked 64-bit length data frame split across chunks",
			chunks: [][]byte{
				append([]byte{0x82, 0x7f, 0, 0, 0, 0, 0, 0x50, 0, 0}, make([]byte, 1024)...),
				make([]byte, 5<<20-1024),
			},
			wantClosed: []bool{false, false},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var watcher websocketCloseWatcher
			got := make([]bool, 0, len(tc.chunks))
			for _, chunk := range tc.chunks {
				got = append(got, watcher.observe(chunk))
			}
			require.Equal(t, tc.wantClosed, got)
		})
	}
}
