package fairqueue

import (
	"context"
	"os"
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
	require.Same(t, index["one"], index["two"])
	for _, bad := range []string{"null", "[{}]", sample[:len(sample)-1] + "," + sample[1:]} {
		_, err := setting.ParsePools(bad)
		require.Error(t, err)
	}
}

func TestBorrowAndDrain(t *testing.T) {
	pools, err := setting.ParsePools(sample)
	require.NoError(t, err)
	p := pools["one"]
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
			p := index["one"]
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
	p := setting.PoolFor("one")
	b := &backend{}
	r := request{b, p, "one", ticket{ID: "a", User: 1}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, id := range []string{"b", "c"} {
		st, err := b.update(ctx, p, join, ticket{ID: id, User: 1})
		require.NoError(t, err)
		require.Equal(t, granted, st)
	}
	done := make(chan error, 1)
	go func() { _, err := r.acquire(ctx, func() {}); done <- err }()
	require.Eventually(t, func() bool { st, _ := r.change(t.Context(), check); return st == queued }, time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	st, err := r.change(t.Context(), check)
	require.NoError(t, err)
	assert.Equal(t, missing, st)
	require.NoError(t, setting.UpdatePools("[]"))
	release, err := Acquire(t.Context(), "one", 1, func() {})
	require.NoError(t, err)
	release()
}

func TestShadowAndLeaseLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, err := setting.ParsePools(sample)
		require.NoError(t, err)
		pool := p["one"]
		pool.Mode = "shadow"
		b := &backend{}
		r := request{b, pool, "one", ticket{ID: "shadow", User: 8}}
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
	p := idx["one"]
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
	release, err := Acquire(t.Context(), "one", 1, func() {})
	assert.ErrorIs(t, err, ErrStore)
	assert.Nil(t, release)
	release, err = Acquire(t.Context(), "unlisted", 1, func() {})
	require.NoError(t, err)
	release()
}
