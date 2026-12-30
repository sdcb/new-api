package controller

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/fairqueue"
	"github.com/QuantumNous/new-api/setting"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestQueueMonitorEndToEnd(t *testing.T) {
	oldDB, oldRedis := model.DB, common.RedisEnabled
	oldPools, err := common.Marshal(setting.CurrentPools())
	require.NoError(t, err)
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	model.DB, common.RedisEnabled = db, false
	t.Cleanup(func() {
		model.DB, common.RedisEnabled = oldDB, oldRedis
		if string(oldPools) == "null" {
			setting.UpdatePools("[]")
		} else {
			setting.UpdatePools(string(oldPools))
		}
		sql, _ := db.DB()
		sql.Close()
	})
	require.NoError(t, db.AutoMigrate(&model.User{}, &model.QueueMinute{}))
	require.NoError(t, db.Create(&model.User{Id: 23, Username: "operator"}).Error)
	require.NoError(t, setting.UpdatePools(`[{"name":"sample","mode":"enforce","models":["test"],"target":1,"limit":2,"reserve":1,"max_queue":2,"per_user":1,"wait_seconds":1}]`))
	query := func(q string) string {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, "/api/log/concurrency?"+q, nil)
		GetConcurrencyMonitor(c)
		return w.Body.String()
	}
	require.Contains(t, query(""), `"name":"sample"`)
	stop := service.StartQueueMonitor()
	defer func() {
		if stop != nil {
			stop()
		}
	}()
	var lease fairqueue.Lease
	require.NoError(t, lease.Select(t.Context(), "test", 0, 23, func() {}))
	defer lease.Release()
	const pool = "pool=sample&mode=enforce"
	live := query(pool)
	require.Contains(t, live, `"active":1`)
	require.Contains(t, live, "operator")
	require.NotContains(t, live, "Until")
	require.Contains(t, query("pool=sample&mode=shadow"), `"success":false`)
	lease.Release()
	stop()
	stop = nil
	require.Contains(t, query(pool+"&minutes=15"), `"direct":1`)
	require.NotContains(t, query("pool=sample&mode=shadow&minutes=15"), "operator")
	require.Contains(t, query(pool+"&minutes=999"), `"success":false`)
}
