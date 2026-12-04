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
	"context"
	"encoding/binary"
	"time"

	extProcPb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"

	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
)

const (
	websocketOpcodeClose = 0x8
	websocketMaskKeyLen  = 4
)

// websocketCloseWatcher finds complete RFC 6455 close frames without retaining
// data-frame payloads. Envoy may split a frame across HttpBody chunks or place
// several frames in one chunk.
type websocketCloseWatcher struct {
	header           [14]byte
	headerLen        int
	headerNeeded     int
	headerParsed     bool
	payloadRemaining uint64
	opcode           byte
	closed           bool
}

func (w *websocketCloseWatcher) observe(chunk []byte) bool {
	for len(chunk) > 0 && !w.closed {
		if w.headerLen < 2 {
			n := min(len(chunk), 2-w.headerLen)
			copy(w.header[w.headerLen:], chunk[:n])
			w.headerLen += n
			chunk = chunk[n:]
			if w.headerLen < 2 {
				continue
			}
			w.headerNeeded = 2
			if mask := w.header[1]&0x80 != 0; mask {
				w.headerNeeded += websocketMaskKeyLen
			}
			switch w.header[1] & 0x7f {
			case 126:
				w.headerNeeded += 2
			case 127:
				w.headerNeeded += 8
			}
		}

		if w.headerLen < w.headerNeeded {
			n := min(len(chunk), w.headerNeeded-w.headerLen)
			copy(w.header[w.headerLen:], chunk[:n])
			w.headerLen += n
			chunk = chunk[n:]
			if w.headerLen < w.headerNeeded {
				continue
			}
		}
		if !w.headerParsed {
			w.finishHeader()
			w.headerParsed = true
		}

		if w.payloadRemaining == 0 {
			if w.opcode == websocketOpcodeClose {
				w.closed = true
			}
			w.resetFrame()
			continue
		}

		n := min(uint64(len(chunk)), w.payloadRemaining)
		chunk = chunk[n:]
		w.payloadRemaining -= n
		if w.payloadRemaining == 0 {
			if w.opcode == websocketOpcodeClose {
				w.closed = true
			}
			w.resetFrame()
		}
	}
	return w.closed
}

func (w *websocketCloseWatcher) finishHeader() {
	w.opcode = w.header[0] & 0x0f
	switch w.header[1] & 0x7f {
	case 126:
		w.payloadRemaining = uint64(binary.BigEndian.Uint16(w.header[2:4]))
	case 127:
		w.payloadRemaining = binary.BigEndian.Uint64(w.header[2:10])
	default:
		w.payloadRemaining = uint64(w.header[1] & 0x7f)
	}
}

func (w *websocketCloseWatcher) resetFrame() {
	w.headerLen = 0
	w.headerNeeded = 0
	w.headerParsed = false
	w.payloadRemaining = 0
	w.opcode = 0
}

func (s *StreamingServer) finishWebSocketResponse(ctx context.Context, reqCtx *RequestContext) {
	if reqCtx.responseComplete {
		return
	}
	reqCtx.responseComplete = true
	reqCtx.responseCompleteTimestamp = time.Now()
	reqCtx.TerminationCause = fwkrh.TerminationCauseNatural
	s.director.HandleResponseBody(ctx, reqCtx, true)
}

func websocketRequestBodyResponse(body []byte, endOfStream bool) *extProcPb.ProcessingResponse {
	return &extProcPb.ProcessingResponse{
		Response: &extProcPb.ProcessingResponse_RequestBody{
			RequestBody: &extProcPb.BodyResponse{
				Response: &extProcPb.CommonResponse{
					BodyMutation: &extProcPb.BodyMutation{
						Mutation: &extProcPb.BodyMutation_StreamedResponse{
							StreamedResponse: &extProcPb.StreamedBodyResponse{
								Body:        body,
								EndOfStream: endOfStream,
							},
						},
					},
				},
			},
		},
	}
}
