package service

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service/fairqueue"
	"github.com/QuantumNous/new-api/setting"
)

// StartQueueMonitor runs off the relay path. Keep at most one failed batch.
func StartQueueMonitor() func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		sample := time.NewTicker(5 * time.Second)
		flush := time.NewTimer(time.Until(time.Now().Truncate(time.Minute).Add(time.Minute)))
		cleanup := time.NewTicker(24 * time.Hour)
		defer sample.Stop()
		defer flush.Stop()
		defer cleanup.Stop()
		var pending []model.QueueMinute
		persist := func() {
			rows := []model.QueueMinute{}
			for k, b := range fairqueue.Drain() {
				data, err := common.Marshal(b)
				if err != nil {
					common.SysError("cannot serialize concurrency metrics")
					continue
				}
				rows = append(rows, model.QueueMinute{PoolName: k.Pool, PolicyMode: k.Mode, Minute: k.Minute, UserID: k.User, Payload: string(data)})
			}
			if err := model.WriteQueueMinutes(append(pending, rows...)); err != nil {
				common.SysError("concurrency metrics write failed; retaining latest batch")
				pending = rows
			} else {
				pending = nil
			}
		}
		for {
			select {
			case <-ctx.Done():
				persist()
				return
			case <-sample.C:
				timeout, stop := context.WithTimeout(ctx, 4*time.Second)
				for _, p := range setting.CurrentPools() {
					if p.Mode == "off" {
						continue
					}
					if s, err := fairqueue.SnapshotFor(timeout, &p); err == nil {
						fairqueue.Sample(&p, s)
					}
				}
				stop()
			case <-flush.C:
				flush.Reset(time.Minute)
				persist()
			case <-cleanup.C:
				if model.ExpireQueueMinutes() != nil {
					common.SysError("concurrency metrics cleanup failed")
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}

type QueueSummary struct {
	Time    int64            `json:"time,omitempty"`
	Counts  map[string]int64 `json:"counts"`
	Peak    *int             `json:"peak"`
	Waiting *int             `json:"waiting"`
	Target  int64            `json:"target,omitempty"`
	Limit   int64            `json:"limit,omitempty"`
	Mean    *float64         `json:"mean"`
	P50     *int             `json:"p50"`
	P95     *int             `json:"p95"`
	P99     *int             `json:"p99"`
	TTFT    *float64         `json:"ttft"`
	TPS     *float64         `json:"tps"`

	hist                                         map[int]int64
	wait, first, responses, tokens, decode, last int64
}

func (s *QueueSummary) add(b fairqueue.Bucket, minute int64, poolGauge, includePeak bool) {
	if s.Counts == nil {
		s.Counts = map[string]int64{}
		s.hist = map[int]int64{}
	}
	if includePeak {
		if s.Peak == nil {
			s.Peak = new(int)
			s.Waiting = new(int)
		}
		*s.Peak = max(*s.Peak, b.Peak)
		*s.Waiting = max(*s.Waiting, b.QueuePeak)
	}
	if poolGauge {
		if minute >= s.last {
			s.Target = b.Counts["target"]
			s.Limit = b.Counts["limit"]
			s.last = minute
		}
		return
	}
	for k, n := range b.Counts {
		s.Counts[k] += n
	}
	for k, n := range b.Wait {
		s.hist[k] += n
	}
	s.wait += b.WaitMS
	s.first += b.FirstMS
	s.responses += b.Responses
	s.tokens += b.Tokens
	s.decode += b.DecodeMS
}
func ratio(n, d int64) *float64 {
	if d <= 0 {
		return nil
	}
	v := float64(n) / float64(d)
	return &v
}
func (s *QueueSummary) finish() {
	s.TTFT = ratio(s.first, s.responses)
	s.TPS = ratio(1000*s.tokens, s.decode)
	var total int64
	bins := make([]int, 0, len(s.hist))
	for ms, n := range s.hist {
		total += n
		bins = append(bins, ms)
	}
	s.Mean = ratio(s.wait, total)
	sort.Ints(bins)
	var seen int64
	for _, ms := range bins {
		seen += s.hist[ms]
		if s.P50 == nil && seen*100 >= total*50 {
			s.P50 = &ms
		}
		if s.P95 == nil && seen*100 >= total*95 {
			s.P95 = &ms
		}
		if s.P99 == nil && seen*100 >= total*99 {
			s.P99 = &ms
		}
	}
}

type QueueHistory struct {
	Users  map[int]*QueueSummary `json:"users"`
	Names  map[int]string        `json:"names"`
	Points []*QueueSummary       `json:"points"`
	Total  QueueSummary          `json:"total"`
}

func ReadQueueHistory(ctx context.Context, pool, mode string, minutes int) (QueueHistory, error) {
	h := QueueHistory{Users: map[int]*QueueSummary{}}
	width := map[int]int64{15: 60, 60: 60, 360: 300, 1440: 900, 10080: 3600}[minutes]
	if width == 0 {
		return h, errors.New("invalid window")
	}
	end := time.Now().Unix() / 60 * 60
	start := end - int64(minutes-1)*60
	first := start / width * width
	for t := first; t <= end; t += width {
		h.Points = append(h.Points, &QueueSummary{Time: t})
	}
	var ids []int
	err := model.ReadQueueMinutes(ctx, pool, mode, start, func(r model.QueueMinute) error {
		if r.Minute > end || r.PoolName != pool || r.PolicyMode != mode {
			return nil
		}
		var b fairqueue.Bucket
		if err := common.UnmarshalJsonStr(r.Payload, &b); err != nil {
			return err
		}
		gauge := r.UserID == 0
		h.Points[(r.Minute-first)/width].add(b, r.Minute, gauge, gauge)
		h.Total.add(b, r.Minute, gauge, gauge)
		if !gauge {
			if h.Users[r.UserID] == nil {
				h.Users[r.UserID] = &QueueSummary{}
				ids = append(ids, r.UserID)
			}
			h.Users[r.UserID].add(b, r.Minute, false, true)
		}
		return nil
	})
	if err != nil {
		return h, err
	}
	for _, s := range h.Points {
		s.finish()
	}
	for _, s := range h.Users {
		s.finish()
	}
	h.Total.finish()
	h.Names, err = model.QueueUserNames(ctx, ids)
	return h, err
}
