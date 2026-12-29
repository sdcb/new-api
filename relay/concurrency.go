package relay

import (
	"context"
	"errors"
	"net/http"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service/fairqueue"
	"github.com/QuantumNous/new-api/setting"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

func admissionError(c *gin.Context, err error) *types.NewAPIError {
	status, key := http.StatusTooManyRequests, "rate_limit.queue_busy"
	switch err {
	case fairqueue.ErrStore:
		status, key = http.StatusServiceUnavailable, "rate_limit.queue_unavailable"
	case context.Canceled, context.DeadlineExceeded:
		status, key = 499, "rate_limit.queue_canceled"
	default:
		c.Header("Retry-After", "1")
	}
	return types.NewErrorWithStatusCode(errors.New(i18n.T(c, key)), types.ErrorCode("concurrency_limit"), status, types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
}

// AcquireConcurrency runs before precharging, stream keepalives and upstream retries.
func AcquireConcurrency(c *gin.Context, model string) (func(), *types.NewAPIError) {
	p := setting.PoolFor(model)
	if p == nil || p.Mode == "off" {
		return func() {}, nil
	}
	ctx, cancel := context.WithCancel(c.Request.Context())
	release, err := fairqueue.Acquire(ctx, model, c.GetInt("id"), cancel)
	if err != nil {
		cancel()
		return nil, admissionError(c, err)
	}
	if p.Mode == "enforce" {
		c.Request = c.Request.WithContext(ctx)
		c.Set("fair_queue_active", true)
	}
	return func() { cancel(); release() }, nil
}

// Only a response.create occupies a slot. While queued there is no upstream
// response to cancel. Route other controls back as independent errors.
func (s *responsesWSSession) acquireConcurrency(c *gin.Context, state *responsesWSCallState, create responsesWSCreateRequest) (func(), *types.NewAPIError) {
	model := create.Request.Model
	p := setting.PoolFor(model)
	if p == nil || p.Mode == "off" {
		return func() {}, nil
	}
	ctx, cancel := context.WithCancel(c.Request.Context())
	defer cancel()
	done := make(chan struct{})
	user := c.GetInt("id")
	var release func()
	var err error
	go func() {
		defer close(done)
		release, err = fairqueue.Acquire(ctx, model, user, func() { s.shutdown(websocket.CloseInternalServerErr, "concurrency lease lost") })
	}()
	for {
		select {
		case <-done:
			if err != nil {
				return nil, admissionError(c, err)
			}
			return release, nil
		case ctrl := <-state.controls:
			var target struct {
				ResponseID string `json:"response_id"`
			}
			if common.Unmarshal(ctrl.body, &target) != nil || target.ResponseID != "" || (ctrl.streamID != "" && ctrl.streamID != create.StreamID) {
				s.sendError(ctrl.eventID, ctrl.streamID, newResponsesWSInvalidRequestError(errors.New("no matching upstream response")))
				continue
			}
			cancel()
			<-done
			if release != nil {
				release()
			}
			return nil, admissionError(c, context.Canceled)
		}
	}
}
