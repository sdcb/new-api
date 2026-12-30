package service

import (
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service/fairqueue"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestQueueHistoryShards(t *testing.T) {
	previous := model.DB
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	model.DB = db
	t.Cleanup(func() { model.DB = previous; sql, _ := db.DB(); sql.Close() })
	require.NoError(t, db.AutoMigrate(&model.QueueMinute{}, &model.User{}))
	require.NoError(t, db.Create(&model.User{Id: 1, Username: "demo"}).Error)
	now := time.Now().Unix() / 60 * 60
	var rows []model.QueueMinute
	put := func(id int, mode string, b fairqueue.Bucket) {
		raw, err := common.Marshal(b)
		require.NoError(t, err)
		rows = append(rows, model.QueueMinute{UserID: id, PolicyMode: mode, PoolName: "test", Minute: now, Payload: string(raw)})
	}
	for _, peak := range []int{3, 5} {
		put(0, "enforce", fairqueue.Bucket{Peak: peak, QueuePeak: 1, Counts: map[string]int64{"target": 4, "limit": 6}})
	}
	put(1, "enforce", fairqueue.Bucket{Peak: 2, Counts: map[string]int64{"waited": 19}, Wait: map[int]int64{100: 19}, WaitMS: 950, Tokens: 20, DecodeMS: 100, Responses: 2, FirstMS: 400})
	put(1, "enforce", fairqueue.Bucket{Peak: 3, Counts: map[string]int64{"timeout": 1}, Wait: map[int]int64{2000: 1}, WaitMS: 2000, Tokens: 80, DecodeMS: 900, Responses: 1, FirstMS: 500})
	put(1, "shadow", fairqueue.Bucket{Counts: map[string]int64{"timeout": 99}})
	require.NoError(t, model.WriteQueueMinutes(rows))
	for _, minutes := range []int{15, 60, 360, 1440, 10080} {
		h, err := ReadQueueHistory(t.Context(), "test", "enforce", minutes)
		require.NoError(t, err)
		require.Equal(t, "demo", h.Names[1])
		require.Equal(t, 5, *h.Total.Peak)
		require.Equal(t, 3, *h.Users[1].Peak)
		require.EqualValues(t, 4, h.Total.Target)
		require.EqualValues(t, 6, h.Total.Limit)
		require.EqualValues(t, 1, h.Total.Counts["timeout"])
		require.Equal(t, 100, *h.Total.P95)
		require.Equal(t, 2000, *h.Total.P99)
		require.Equal(t, 147.5, *h.Total.Mean)
		require.EqualValues(t, 300, *h.Total.TTFT)
		require.EqualValues(t, 100, *h.Total.TPS)
		require.Nil(t, h.Points[0].P50)
		require.Nil(t, h.Points[0].Peak)
	}
	_, err = ReadQueueHistory(t.Context(), "test", "enforce", 99999)
	require.Error(t, err)
}
