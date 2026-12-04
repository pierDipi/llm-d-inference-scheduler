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

	"github.com/llm-d/llm-d-router/pkg/common/envoy"
	errcommon "github.com/llm-d/llm-d-router/pkg/common/error"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/metrics"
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
	maskKey          [4]byte
	closeCode        [2]byte
	closeCodeLen     int
	closeMaskIndex   int
	headerLen        int
	headerNeeded     int
	headerParsed     bool
	payloadRemaining uint64
	opcode           byte
	closed           bool
	frames           int
}

type websocketObservation struct {
	closed       bool
	frames       int
	closeCode    uint16
	hasCloseCode bool
}

func (w *websocketCloseWatcher) observe(chunk []byte) websocketObservation {
	startingFrames := w.frames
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
			w.completeFrame()
			continue
		}

		n := min(uint64(len(chunk)), w.payloadRemaining)
		if w.opcode == websocketOpcodeClose && w.closeCodeLen < 2 {
			codeBytes := min(len(chunk), 2-w.closeCodeLen)
			for i := 0; i < codeBytes; i++ {
				b := chunk[i]
				if w.header[1]&0x80 != 0 {
					b ^= w.maskKey[(w.closeMaskIndex+i)%websocketMaskKeyLen]
				}
				w.closeCode[w.closeCodeLen+i] = b
			}
			w.closeCodeLen += codeBytes
			if w.header[1]&0x80 != 0 {
				w.closeMaskIndex = (w.closeMaskIndex + codeBytes) % websocketMaskKeyLen
			}
		}
		chunk = chunk[n:]
		w.payloadRemaining -= n
		if w.payloadRemaining == 0 {
			w.completeFrame()
		}
	}
	return websocketObservation{
		closed:       w.closed,
		frames:       w.frames - startingFrames,
		closeCode:    binary.BigEndian.Uint16(w.closeCode[:]),
		hasCloseCode: w.closed && w.closeCodeLen >= 2,
	}
}

func (w *websocketCloseWatcher) finishHeader() {
	w.opcode = w.header[0] & 0x0f
	lengthBytes := 0
	switch w.header[1] & 0x7f {
	case 126:
		lengthBytes = 2
		w.payloadRemaining = uint64(binary.BigEndian.Uint16(w.header[2:4]))
	case 127:
		lengthBytes = 8
		w.payloadRemaining = binary.BigEndian.Uint64(w.header[2:10])
	default:
		w.payloadRemaining = uint64(w.header[1] & 0x7f)
	}
	if w.header[1]&0x80 != 0 {
		copy(w.maskKey[:], w.header[2+lengthBytes:6+lengthBytes])
	}
}

func (w *websocketCloseWatcher) resetFrame() {
	w.headerLen = 0
	w.headerNeeded = 0
	w.headerParsed = false
	w.payloadRemaining = 0
	w.opcode = 0
}

func (w *websocketCloseWatcher) completeFrame() {
	w.frames++
	if w.opcode == websocketOpcodeClose {
		w.closed = true
	}
	w.resetFrame()
}

type websocketCloseStatus struct {
	direction string
	code      uint16
	hasCode   bool
	cause     fwkrh.TerminationCause
	error     bool
}

func websocketCloseStatusFromObservation(direction string, observation websocketObservation) websocketCloseStatus {
	status := websocketCloseStatus{
		direction: direction,
		code:      observation.closeCode,
		hasCode:   observation.hasCloseCode,
		cause:     fwkrh.TerminationCauseNatural,
	}
	if observation.hasCloseCode && websocketCloseCodeIsError(observation.closeCode) {
		status.cause = fwkrh.TerminationCauseError
		status.error = true
	}
	return status
}

func websocketCloseStatusWithoutFrame(direction string, cause fwkrh.TerminationCause) websocketCloseStatus {
	return websocketCloseStatus{direction: direction, cause: cause, error: cause == fwkrh.TerminationCauseError}
}

func websocketCloseCodeIsError(code uint16) bool {
	return code >= 1002 && code <= 1015
}

func websocketCloseCodeLabel(status websocketCloseStatus) string {
	if !status.hasCode {
		return "none"
	}
	switch status.code {
	case 1000:
		return "normal"
	case 1001:
		return "going_away"
	case 1002:
		return "protocol_error"
	case 1003:
		return "unsupported_data"
	case 1007:
		return "invalid_payload"
	case 1008:
		return "policy_violation"
	case 1009:
		return "message_too_large"
	case 1010:
		return "missing_extension"
	case 1011:
		return "internal_error"
	default:
		return "application"
	}
}

func (s *StreamingServer) finishWebSocketResponse(ctx context.Context, reqCtx *RequestContext, status websocketCloseStatus) {
	if reqCtx.responseComplete {
		return
	}
	reqCtx.responseComplete = true
	reqCtx.responseCompleteTimestamp = time.Now()
	reqCtx.TerminationCause = status.cause
	if status.error && reqCtx.responseStatusCode == "" {
		reqCtx.responseStatusCode = errcommon.ModelServerError
	}
	s.recordWebSocketSessionEnd(ctx, reqCtx, status)
	s.director.HandleResponseBody(ctx, reqCtx, true)
}

func (s *StreamingServer) recordWebSocketSessionEnd(ctx context.Context, reqCtx *RequestContext, status websocketCloseStatus) {
	fairnessID, priority := extractFairnessAndPriority(reqCtx)
	if reqCtx.websocketSessionActive {
		metrics.DecWebSocketSessions(reqCtx.IncomingModelName, reqCtx.TargetModelName, reqCtx.apiSurface, fairnessID, priority)
		metrics.RecordWebSocketSessionDuration(ctx, reqCtx.IncomingModelName, reqCtx.TargetModelName, reqCtx.apiSurface, fairnessID, priority,
			reqCtx.RequestReceivedTimestamp, reqCtx.responseCompleteTimestamp)
		metrics.RecordWebSocketClose(reqCtx.IncomingModelName, reqCtx.TargetModelName, reqCtx.apiSurface, fairnessID, priority,
			status.direction, websocketCloseCodeLabel(status))
		reqCtx.websocketSessionActive = false
	}
}

func websocketRequestBodyResponses(body []byte, endOfStream bool) []*extProcPb.ProcessingResponse {
	commonResponses := envoy.BuildChunkedBodyResponses(body, endOfStream)
	responses := make([]*extProcPb.ProcessingResponse, 0, len(commonResponses))
	for _, commonResponse := range commonResponses {
		responses = append(responses, &extProcPb.ProcessingResponse{
			Response: &extProcPb.ProcessingResponse_RequestBody{
				RequestBody: &extProcPb.BodyResponse{
					Response: commonResponse,
				},
			},
		})
	}
	return responses
}

func recordWebSocketFrames(ctx context.Context, reqCtx *RequestContext, direction string, observation websocketObservation, byteCount int) {
	if observation.frames == 0 && byteCount == 0 {
		return
	}
	fairnessID, priority := extractFairnessAndPriority(reqCtx)
	metrics.RecordWebSocketFrames(reqCtx.IncomingModelName, reqCtx.TargetModelName, reqCtx.apiSurface,
		fairnessID, priority, direction, observation.frames)
	metrics.RecordWebSocketFrameBytes(ctx, reqCtx.IncomingModelName, reqCtx.TargetModelName, reqCtx.apiSurface,
		fairnessID, priority, direction, byteCount)
}

func recordWebSocketFirstFrame(ctx context.Context, reqCtx *RequestContext, byteCount int) {
	if byteCount == 0 || reqCtx.websocketFirstFrameRecorded {
		return
	}
	reqCtx.websocketFirstFrameRecorded = true
	reqCtx.firstTokenTimestamp = time.Now()
	fairnessID, priority := extractFairnessAndPriority(reqCtx)
	metrics.RecordWebSocketFirstFrameLatency(ctx, reqCtx.IncomingModelName, reqCtx.TargetModelName,
		reqCtx.apiSurface, fairnessID, priority, reqCtx.RequestReceivedTimestamp, reqCtx.firstTokenTimestamp)
}

func recordWebSocketSessionStart(reqCtx *RequestContext) {
	fairnessID, priority := extractFairnessAndPriority(reqCtx)
	metrics.RecordWebSocketSession(reqCtx.IncomingModelName, reqCtx.TargetModelName, reqCtx.apiSurface, fairnessID, priority)
	metrics.IncWebSocketSessions(reqCtx.IncomingModelName, reqCtx.TargetModelName, reqCtx.apiSurface, fairnessID, priority)
	reqCtx.websocketSessionActive = true
}
