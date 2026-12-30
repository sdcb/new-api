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
	status, key := http.StatusTooManyRequests, i18n.MsgQueueBusy
	switch err {
	case fairqueue.ErrStore:
		status, key = http.StatusServiceUnavailable, i18n.MsgQueueUnavailable
	case context.Canceled, context.DeadlineExceeded:
		status, key = 499, i18n.MsgQueueCanceled
	default:
		c.Header("Retry-After", "1")
	}
	return types.NewErrorWithStatusCode(errors.New(i18n.T(c, key)), types.ErrorCode("concurrency_limit"), status, types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
}

// Concurrency tracks admission across HTTP retries, including changes of upstream.
type Concurrency struct {
	slot   fairqueue.Lease
	cancel context.CancelFunc
}

func (a *Concurrency) Release() {
	a.slot.Release()
	if a.cancel != nil {
		a.cancel()
	}
}

func (a *Concurrency) Select(c *gin.Context, model string, channel int) *types.NewAPIError {
	if a.cancel == nil {
		if p := setting.PoolFor(model, channel); p == nil || p.Mode == "off" {
			return nil
		}
		ctx, cancel := context.WithCancel(c.Request.Context())
		a.cancel = cancel
		c.Request = c.Request.WithContext(ctx)
	}
	if err := a.slot.Select(c.Request.Context(), model, channel, c.GetInt("id"), a.cancel); err != nil {
		return admissionError(c, err)
	}
	c.Set("fair_queue_decision", a.slot.Decision())
	c.Set("fair_queue_active", a.slot.Enforced())
	return nil
}

// Only a response.create occupies a slot. While queued there is no upstream
// response to cancel. Route other controls back as independent errors.
func (s *responsesWSSession) acquireConcurrency(c *gin.Context, state *responsesWSCallState, create responsesWSCreateRequest, slot *fairqueue.Lease, channel int) *types.NewAPIError {
	model := create.Request.Model
	p := setting.PoolFor(model, channel)
	if p == nil || p.Mode == "off" {
		slot.Release()
		c.Set("fair_queue_decision", nil)
		return nil
	}
	ctx, cancel := context.WithCancel(c.Request.Context())
	defer cancel()
	done := make(chan struct{})
	user := c.GetInt("id")

	var err error
	go func() {
		defer close(done)
		err = slot.Select(ctx, model, channel, user, func() { s.shutdown(websocket.CloseInternalServerErr, "concurrency lease lost") })
	}()
	for {
		select {
		case <-done:
			c.Set("fair_queue_decision", slot.Decision())
			if err != nil {
				return admissionError(c, err)
			}
			return nil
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
			slot.Release()
			return admissionError(c, context.Canceled)
		}
	}
}
