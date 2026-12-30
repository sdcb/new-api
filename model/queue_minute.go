package model

import (
	"context"
	"time"

	"gorm.io/gorm"
)

// QueueMinute is an additive shard. Replicas can flush independently without
// overwriting each other's counters. UserID zero holds the pool's gauges.
type QueueMinute struct {
	ID         int64  `gorm:"primaryKey"`
	PoolName   string `gorm:"size:48;index:idx_queue_window,priority:1"`
	PolicyMode string `gorm:"size:12;index:idx_queue_window,priority:2"`
	Minute     int64  `gorm:"index:idx_queue_window,priority:3;index"`
	UserID     int
	Payload    string `gorm:"type:text"`
}

func WriteQueueMinutes(rows []QueueMinute) error {
	if len(rows) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error { return tx.CreateInBatches(rows, 100).Error })
}
func ExpireQueueMinutes() error {
	return DB.Where("minute < ?", time.Now().Add(-30*24*time.Hour).Unix()).Delete(&QueueMinute{}).Error
}
func ReadQueueMinutes(ctx context.Context, pool, mode string, since int64, visit func(QueueMinute) error) error {
	var rows []QueueMinute
	return DB.WithContext(ctx).Where("pool_name = ? AND policy_mode = ? AND minute >= ?", pool, mode, since).FindInBatches(&rows, 500, func(tx *gorm.DB, _ int) error {
		for _, r := range rows {
			if err := visit(r); err != nil {
				return err
			}
		}
		return nil
	}).Error
}

func QueueUserNames(ctx context.Context, ids []int) (map[int]string, error) {
	names := make(map[int]string, len(ids))
	for len(ids) > 0 {
		n := min(500, len(ids))
		var users []User
		if err := DB.WithContext(ctx).Select("id", "username").Where("id IN ?", ids[:n]).Find(&users).Error; err != nil {
			return nil, err
		}
		for _, u := range users {
			names[u.Id] = u.Username
		}
		ids = ids[n:]
	}
	return names, nil
}
