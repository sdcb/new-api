package controller

import (
	"context"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/fairqueue"
	"github.com/QuantumNous/new-api/setting"
	"github.com/gin-gonic/gin"
)

func GetConcurrencyMonitor(c *gin.Context) {
	pools := setting.CurrentPools()
	name, mode := c.Query("pool"), c.Query("mode")
	if name == "" {
		common.ApiSuccess(c, pools)
		return
	}
	for _, p := range pools {
		if p.Name != name {
			continue
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
		defer cancel()
		if window := c.Query("minutes"); window != "" && (mode == "shadow" || mode == "enforce") {
			minutes, _ := strconv.Atoi(window)
			history, err := service.ReadQueueHistory(ctx, name, mode, minutes)
			if err != nil {
				common.ApiErrorT(c, "Could not load concurrency history")
				return
			}
			common.ApiSuccess(c, history)
			return
		}
		if mode != p.Mode || mode == "off" {
			break
		}
		live, err := fairqueue.SnapshotFor(ctx, &p)
		if err != nil {
			common.ApiErrorT(c, "Concurrency pool unavailable")
			return
		}
		ids := make([]int, 0, len(live.Users))
		for id := range live.Users {
			ids = append(ids, id)
		}
		names, err := model.QueueUserNames(ctx, ids)
		if err != nil {
			common.ApiErrorT(c, "Could not load users")
			return
		}
		common.ApiSuccess(c, gin.H{"snapshot": live, "names": names})
		return
	}
	common.ApiErrorT(c, "Invalid concurrency pool or mode")
}
