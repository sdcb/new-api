package fairqueue

import (
	"context"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting"
)

type Occupancy struct {
	Active   int `json:"active"`
	Waiting  int `json:"waiting"`
	Reserved int `json:"reserved"`
}
type Snapshot struct {
	Occupancy
	Users map[int]*Occupancy `json:"users"`
}

// Snapshot reads without pruning, promoting or extending a lease.
func SnapshotFor(ctx context.Context, p *setting.ConcurrencyPool) (Snapshot, error) {
	key := "fairqueue:v1:" + p.Mode + ":" + p.Name
	var s state
	now := time.Now().UnixMilli()
	if common.RedisEnabled {
		if common.RDB == nil {
			return Snapshot{}, ErrStore
		}
		v, err := readPool.Run(ctx, common.RDB, []string{key}).Slice()
		if err != nil {
			return Snapshot{}, err
		}
		if raw := v[0].(string); raw != "" {
			if err = common.UnmarshalJsonStr(raw, &s); err != nil {
				return Snapshot{}, err
			}
		}
		now = v[1].(int64)
	} else {
		memory.mu.Lock()
		defer memory.mu.Unlock()
		if x := memory.local[key]; x != nil {
			s = *x
		}
	}
	return s.snapshot(now), nil
}
func (s *state) snapshot(now int64) Snapshot {
	a := Snapshot{Users: map[int]*Occupancy{}}
	for i, list := range [][]ticket{s.Active, s.Waiting} {
		for _, t := range list {
			if t.Until <= now {
				continue
			}
			if a.Users[t.User] == nil {
				a.Users[t.User] = &Occupancy{}
			}
			u := a.Users[t.User]
			if i == 1 {
				a.Waiting++
				u.Waiting++
				continue
			}
			a.Active++
			u.Active++
			if t.Reserved {
				a.Reserved++
				u.Reserved++
			}
		}
	}
	return a
}

type Decision struct {
	Pool       string `json:"pool"`
	Mode       string `json:"mode"`
	Outcome    string `json:"outcome"`
	WaitMS     int64  `json:"wait_ms"`
	Active     int    `json:"active"`
	UserActive int    `json:"user_active"`
	Waiting    int    `json:"waiting"`
	Reserved   bool   `json:"reserved"`
	Queued     bool   `json:"-"`
	UserFull   bool   `json:"-"`
	grantedAt  time.Time
	user       int
}

func (d *Decision) finish(r request, start time.Time, err error) {
	d.Pool, d.Mode, d.user = r.pool.Name, r.pool.Mode, r.User
	d.grantedAt = time.Now()
	if d.Queued {
		d.WaitMS = d.grantedAt.Sub(start).Milliseconds()
	}
	switch err {
	case nil:
		d.Outcome = "direct"
		if d.Queued {
			d.Outcome = "waited"
		}
	case ErrBusy:
		d.Outcome = "pool_full"
		if d.UserFull {
			d.Outcome = "user_full"
		}
	case ErrWait:
		d.Outcome = "timeout"
	case context.Canceled, context.DeadlineExceeded:
		d.Outcome = "canceled"
	default:
		d.Outcome = "unavailable"
	}
	record(r, d.Outcome, d)
}
func (l *Lease) Decision() *Decision { return l.decision }

// Details is evaluated when the usage row is written, before the deferred release.
func (d *Decision) Details(firstMS float64, tokens int, elapsedMS int64) any {
	if d == nil {
		return nil
	}
	held := time.Since(d.grantedAt).Milliseconds()
	if firstMS > 0 && tokens > 0 {
		update(Key{Pool: d.Pool, Mode: d.Mode, User: d.user}, func(b *Bucket) {
			b.FirstMS += int64(firstMS)
			b.Responses++
			if tokens > 1 && elapsedMS > int64(firstMS) {
				b.Tokens += int64(tokens - 1)
				b.DecodeMS += elapsedMS - int64(firstMS)
			}
		})
	}
	return struct {
		Decision
		Held int64 `json:"held_ms"`
	}{*d, held}
}

type Key struct {
	Pool, Mode string
	User       int
	Minute     int64
}

// Counts and sparse histograms are additive across nodes and partial flushes.
type Bucket struct {
	Counts                               map[string]int64 `json:"counts,omitempty"`
	Wait                                 map[int]int64    `json:"wait,omitempty"`
	WaitMS                               int64            `json:"wait_ms,omitempty"`
	Peak                                 int              `json:"peak,omitempty"`
	QueuePeak                            int              `json:"queue_peak,omitempty"`
	FirstMS, Responses, Tokens, DecodeMS int64
}

var collector = struct {
	sync.Mutex
	overflow bool
	data     map[Key]*Bucket
}{data: make(map[Key]*Bucket)}

func update(k Key, f func(*Bucket)) {
	k.Minute = time.Now().Unix() / 60 * 60
	collector.Lock()
	defer collector.Unlock()
	b := collector.data[k]
	if b == nil {
		if len(collector.data) >= 50000 {
			collector.overflow = true
			return
		}
		b = &Bucket{Counts: map[string]int64{}, Wait: map[int]int64{}}
		collector.data[k] = b
	}
	f(b)
}

func record(r request, outcome string, d *Decision) {
	update(Key{Pool: r.pool.Name, Mode: r.pool.Mode, User: r.User}, func(b *Bucket) {
		b.Counts[outcome]++
		if d == nil {
			return
		}
		if d.Reserved && (outcome == "direct" || outcome == "waited") {
			b.Counts["reserved"]++
		}
		if d.Queued {
			// Round up to 100 ms so long queues have bounded storage.
			b.Wait[int((d.WaitMS+99)/100)*100]++
			b.WaitMS += d.WaitMS
		}
		peak := d.UserActive
		if outcome == "direct" {
			peak++
		}
		b.Peak = max(b.Peak, peak)
	})
}

// Observe joins as well as periodic samples so short bursts appear in the peaks.
func observeJoin(p *setting.ConcurrencyPool, d *Decision, status result) {
	a, q := d.Active, d.Waiting
	if status == granted {
		a++
	}
	if status == queued {
		q++
	}
	samplePool(p, Occupancy{Active: a, Waiting: q})
}

func samplePool(p *setting.ConcurrencyPool, s Occupancy) {
	update(Key{Pool: p.Name, Mode: p.Mode}, func(b *Bucket) {
		b.Peak = max(b.Peak, s.Active)
		b.QueuePeak = max(b.QueuePeak, s.Waiting)
		b.Counts["target"] = int64(p.Target)
		b.Counts["limit"] = int64(p.Limit)
	})
}
func Sample(p *setting.ConcurrencyPool, s Snapshot) {
	samplePool(p, s.Occupancy)
	for user, x := range s.Users {
		update(Key{Pool: p.Name, Mode: p.Mode, User: user}, func(b *Bucket) {
			b.Peak = max(b.Peak, x.Active)
			b.QueuePeak = max(b.QueuePeak, x.Waiting)
		})
	}
}
func Drain() map[Key]*Bucket {
	collector.Lock()
	overflow := collector.overflow
	collector.overflow = false
	old := collector.data
	collector.data = make(map[Key]*Bucket)
	collector.Unlock()
	if overflow {
		common.SysError("concurrency metric capacity exceeded; some samples dropped")
	}
	return old
}
