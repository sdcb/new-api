package fairqueue

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting"
	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const sample = `[{"name":"demo","mode":"enforce","models":["one","two"],"target":2,"limit":3,"reserve":1,"max_queue":3,"per_user":2,"wait_seconds":2}]`

func TestPoolSettings(t *testing.T) {
	index, err := setting.ParsePools(sample)
	require.NoError(t, err)
	require.Same(t, index.Models["one"], index.Models["two"])
	for _, bad := range []string{"null", "[{}]", sample[:len(sample)-1] + "," + sample[1:]} {
		_, err := setting.ParsePools(bad)
		require.Error(t, err)
	}
}

func TestBorrowAndDrain(t *testing.T) {
	pools, err := setting.ParsePools(sample)
	require.NoError(t, err)
	p := pools.Models["one"]
	var s state
	for _, tc := range []struct {
		op   action
		user int
		id   string
		want result
	}{
		{join, 1, "a", granted}, {join, 1, "b", granted}, {join, 1, "c", queued}, {join, 1, "d", queued}, {join, 1, "e", full},
		{join, 2, "f", granted}, {join, 3, "g", queued}, {join, 4, "h", full},
		{leave, 1, "a", missing}, {check, 3, "g", granted}, {check, 1, "c", queued},
		{leave, 3, "g", missing}, {check, 1, "c", queued}, {leave, 2, "f", missing}, {check, 1, "c", granted}, {check, 1, "d", queued},
	} {
		got, _ := s.step(p, 0, tc.op, ticket{ID: tc.id, User: tc.user})
		require.Equal(t, tc.want, got, tc.id)
	}
	st, _ := s.step(p, 2000, check, ticket{ID: "d"})
	assert.Equal(t, missing, st)
	st, _ = s.step(p, 10000, renew, ticket{ID: "c"})
	require.Equal(t, granted, st)
	st, _ = s.step(p, leaseMS, check, ticket{ID: "b"})
	assert.Equal(t, missing, st)
	st, _ = s.step(p, leaseMS, check, ticket{ID: "c"})
	assert.Equal(t, granted, st)
}

func TestContendedSlot(t *testing.T) {
	for _, kind := range []string{"memory", "redis", "external"} {
		t.Run(kind, func(t *testing.T) {
			addr := os.Getenv("TEST_FAIRQUEUE_REDIS")
			if kind == "external" && addr == "" {
				t.Skip("no test Redis")
			}
			if kind == "redis" {
				addr = miniredis.RunT(t).Addr()
			}
			index, err := setting.ParsePools(sample)
			require.NoError(t, err)
			p := index.Models["one"]
			p.Name = common.GetUUID()
			p.Target = 1
			p.Limit = 1
			var workers [2]*backend
			workers[0] = &backend{}
			workers[1] = workers[0]
			if kind != "memory" {
				for i := range workers {
					client := redis.NewClient(&redis.Options{Addr: addr})
					defer client.Close()
					workers[i] = &backend{client: client}
				}
			}
			ctx := t.Context()
			var wg sync.WaitGroup
			var statuses [2]result
			var errs [2]error
			a, b := ticket{ID: "a", User: 1}, ticket{ID: "b", User: 2}
			reqs := []ticket{a, b}
			gate := make(chan struct{})
			for i, w := range workers {
				wg.Go(func() { <-gate; statuses[i], errs[i] = w.update(ctx, p, join, reqs[i]) })
			}
			close(gate)
			wg.Wait()
			for _, e := range errs {
				require.NoError(t, e)
			}
			require.ElementsMatch(t, []result{granted, queued}, statuses[:])
			if statuses[1] == granted {
				a, b = b, a
			}
			_, err = workers[0].update(ctx, p, leave, a)
			require.NoError(t, err)
			st, err := workers[1].update(ctx, p, check, b)
			require.NoError(t, err)
			require.Equal(t, granted, st)
			_, err = workers[0].update(ctx, p, leave, b)
			require.NoError(t, err)
		})
	}
}

func TestQueuedCancellationAndReconfiguration(t *testing.T) {
	require.NoError(t, setting.UpdatePools(sample))
	t.Cleanup(func() { setting.UpdatePools("[]") })
	p := setting.PoolFor("one", 0)
	b := &backend{}
	r := request{b, p, "one", 0, ticket{ID: "a", User: 1}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, id := range []string{"b", "c"} {
		st, err := b.update(ctx, p, join, ticket{ID: id, User: 1})
		require.NoError(t, err)
		require.Equal(t, granted, st)
	}
	done := make(chan error, 1)
	trace := &Decision{}
	go func() { _, err := r.acquire(ctx, func() {}, trace); done <- err }()
	require.Eventually(t, func() bool { st, _ := r.change(t.Context(), check); return st == queued }, time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Equal(t, "canceled", trace.Outcome)
	st, err := r.change(t.Context(), check)
	require.NoError(t, err)
	assert.Equal(t, missing, st)
	require.NoError(t, setting.UpdatePools("[]"))
	var slot Lease
	err = slot.Select(t.Context(), "one", 0, 1, func() {})
	require.NoError(t, err)
	slot.Release()
}

func TestShadowAndLeaseLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, err := setting.ParsePools(sample)
		require.NoError(t, err)
		pool := p.Models["one"]
		pool.Mode = "shadow"
		b := &backend{}
		r := request{b, pool, "one", 0, ticket{ID: "shadow", User: 8}}
		release := r.observe()
		synctest.Wait()
		st, err := r.change(t.Context(), check)
		require.NoError(t, err)
		assert.Equal(t, granted, st)
		time.Sleep(35 * time.Second)
		st, err = r.change(t.Context(), check)
		require.NoError(t, err)
		assert.Equal(t, granted, st)
		release()
		synctest.Wait()
		st, err = r.change(t.Context(), check)
		require.NoError(t, err)
		assert.Equal(t, missing, st)
		lost := false
		release, err = r.acquire(t.Context(), func() { lost = true })
		require.NoError(t, err)
		r.release()
		time.Sleep(11 * time.Second)
		synctest.Wait()
		assert.True(t, lost)
		release()
		release()
	})
}

func TestEqualOccupancyRotatesUsers(t *testing.T) {
	idx, err := setting.ParsePools(sample)
	require.NoError(t, err)
	p := idx.Models["one"]
	p.Target = 1
	p.Limit = 1
	var s state
	for _, req := range []ticket{{ID: "first", User: 1}, {ID: "a1", User: 2}, {ID: "a2", User: 2}, {ID: "b1", User: 3}} {
		s.step(p, 0, join, req)
	}
	for _, id := range []string{"first", "a1", "b1", "a2"} {
		require.Len(t, s.Active, 1)
		require.Equal(t, id, s.Active[0].ID)
		s.step(p, 1, leave, ticket{ID: id})
	}
}

func TestRedisFailureDoesNotAdmitLocally(t *testing.T) {
	old, enabled := common.RDB, common.RedisEnabled
	t.Cleanup(func() { common.RDB, common.RedisEnabled = old, enabled; setting.UpdatePools("[]") })
	require.NoError(t, setting.UpdatePools(sample))
	common.RedisEnabled = true
	common.RDB = redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	require.NoError(t, common.RDB.Close())
	var slot Lease
	err := slot.Select(t.Context(), "one", 0, 1, func() {})
	assert.ErrorIs(t, err, ErrStore)
	assert.False(t, slot.Enforced())
	err = slot.Select(t.Context(), "unlisted", 0, 1, func() {})
	require.NoError(t, err)
	slot.Release()
}

const channelPools = `[
{"name":"primary","mode":"enforce","channels":[41,42],"target":1,"limit":1,"reserve":0,"max_queue":2,"per_user":1,"wait_seconds":2},
{"name":"fallback","mode":"enforce","models":["shared"],"target":1,"limit":1,"reserve":0,"max_queue":2,"per_user":1,"wait_seconds":2}
]`

func TestChannelPoolSelection(t *testing.T) {
	require.NoError(t, setting.UpdatePools(channelPools))
	t.Cleanup(func() { setting.UpdatePools("[]") })
	require.Same(t, setting.PoolFor("shared", 41), setting.PoolFor("other", 42))
	require.Equal(t, "primary", setting.PoolFor("shared", 41).Name)
	require.Equal(t, "fallback", setting.PoolFor("shared", 43).Name)
	for _, bad := range []string{`"channels":[]`, `"channels":[0]`, `"channels":[-1]`, `"channels":[41,41]`, `"models":["other"],"channels":[41]`} {
		require.Error(t, setting.UpdatePools(strings.Replace(channelPools, `"channels":[41,42]`, bad, 1)))
	}
	require.Error(t, setting.UpdatePools(strings.Replace(channelPools, `"models":["shared"]`, `"channels":[42]`, 1)))
	require.Equal(t, "primary", setting.PoolFor("shared", 41).Name)
	require.NoError(t, setting.UpdatePools(strings.Replace(channelPools, "enforce", "shadow", 1)))
	require.Equal(t, "shadow", setting.PoolFor("shared", 41).Mode)
	require.NoError(t, setting.UpdatePools(strings.Replace(channelPools, "enforce", "off", 1)))
	require.Equal(t, "fallback", setting.PoolFor("shared", 41).Name)
}

func TestChannelPoolRetry(t *testing.T) {
	for _, kind := range []string{"memory", "redis", "external"} {
		t.Run(kind, func(t *testing.T) {
			old, enabled := common.RDB, common.RedisEnabled
			t.Cleanup(func() { common.RDB, common.RedisEnabled = old, enabled; setting.UpdatePools("[]") })
			common.RedisEnabled = kind != "memory"
			if common.RedisEnabled {
				addr := os.Getenv("TEST_FAIRQUEUE_REDIS")
				if kind == "redis" {
					addr = miniredis.RunT(t).Addr()
				}
				if addr == "" {
					t.Skip("no test Redis")
				}
				client := redis.NewClient(&redis.Options{Addr: addr})
				defer client.Close()
				common.RDB = client
			}
			require.NoError(t, setting.UpdatePools(channelPools))
			var original, blocked, other Lease
			defer original.Release()
			defer blocked.Release()
			defer other.Release()
			selectChannel := func(l *Lease, id int) error { return l.Select(t.Context(), "shared", id, 1, func() {}) }
			require.NoError(t, selectChannel(&original, 41))
			require.NoError(t, selectChannel(&original, 42))
			require.NoError(t, selectChannel(&blocked, 43))
			// A different pool must be reachable while the retry waits on fallback.
			result := make(chan error, 1)
			go func() { result <- selectChannel(&original, 43) }()
			err := selectChannel(&other, 41)
			blocked.Release()
			retryErr := <-result
			require.NoError(t, err)
			require.NoError(t, retryErr)
			require.Equal(t, "fallback", original.pool.Name)
			require.Equal(t, "primary", other.pool.Name)
			require.NoError(t, original.Select(t.Context(), "unlisted", 44, 1, func() {}))
			require.False(t, original.Enforced())
			require.NoError(t, selectChannel(&blocked, 43))
		})
	}
}
func TestQueueMonitorSnapshots(t *testing.T) {
	server := miniredis.RunT(t)
	old, enabled := common.RDB, common.RedisEnabled
	common.RDB = redis.NewClient(&redis.Options{Addr: server.Addr()})
	common.RedisEnabled = true
	t.Cleanup(func() { common.RDB.Close(); common.RDB = old; common.RedisEnabled = enabled })
	p, err := setting.ParsePools(sample)
	require.NoError(t, err)
	pool := p.Models["one"]
	b := &backend{client: common.RDB}
	for i, tc := range []struct {
		user               int
		want               result
		reserved, userFull bool
	}{
		{1, granted, false, false}, {1, granted, false, false}, {2, granted, true, false},
		{1, queued, false, false}, {1, queued, false, false}, {1, full, false, true},
		{3, queued, false, false}, {4, full, false, false},
	} {
		d := &Decision{}
		status, err := b.update(t.Context(), pool, join, ticket{ID: string(rune('a' + i)), User: tc.user}, d)
		require.NoError(t, err)
		require.Equal(t, tc.want, status)
		require.Equal(t, tc.reserved, d.Reserved)
		require.Equal(t, tc.userFull, d.UserFull)
	}
	key := "fairqueue:v1:enforce:demo"
	before, _ := server.Get(key)
	live, err := SnapshotFor(t.Context(), pool)
	require.NoError(t, err)
	require.Equal(t, Occupancy{Active: 3, Waiting: 3, Reserved: 1}, live.Occupancy)
	require.Equal(t, 2, live.Users[1].Waiting)
	require.Equal(t, 1, live.Users[2].Reserved)
	after, _ := server.Get(key)
	require.Equal(t, before, after)
	pool.Mode = "shadow"
	simulated, err := SnapshotFor(t.Context(), pool)
	require.NoError(t, err)
	require.Empty(t, simulated.Users)
	s := state{Active: []ticket{{User: 1, Until: 42}}, Waiting: []ticket{{User: 2, Until: 43}}}
	require.Equal(t, Occupancy{Waiting: 1}, s.snapshot(42).Occupancy)
}

func TestQueueMonitorOutcomes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		require.NoError(t, setting.UpdatePools(sample))
		defer setting.UpdatePools("[]")
		Drain()
		defer Drain()
		p := setting.PoolFor("one", 0)
		b := &backend{}
		r := request{b, p, "one", 0, ticket{ID: "test", User: 9}}
		for _, id := range []string{"a", "b"} {
			_, err := b.update(t.Context(), p, join, ticket{ID: id, User: 9})
			require.NoError(t, err)
		}
		d := &Decision{}
		_, err := r.acquire(t.Context(), func() {}, d)
		require.ErrorIs(t, err, ErrWait)
		require.Equal(t, "timeout", d.Outcome)
		require.EqualValues(t, 2000, d.WaitMS)
		go func() { time.Sleep(time.Millisecond * 30); b.update(t.Context(), p, leave, ticket{ID: "a"}) }()
		release, err := r.acquire(t.Context(), func() {}, d)
		require.NoError(t, err)
		require.Equal(t, "waited", d.Outcome)
		require.EqualValues(t, 150, d.WaitMS)
		require.NotNil(t, d.Details(300, 51, 800))
		release()
		for k, bucket := range Drain() {
			if k.User != 9 {
				continue
			}
			require.EqualValues(t, 1, bucket.Counts["timeout"])
			require.EqualValues(t, 1, bucket.Counts["waited"])
			require.EqualValues(t, 1, bucket.Wait[200])
			require.EqualValues(t, 50, bucket.Tokens)
			return
		}
		t.Fatal("missing admission metrics")
	})
}
