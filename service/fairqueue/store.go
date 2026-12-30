package fairqueue

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting"
	"github.com/go-redis/redis/v8"
)

type backend struct {
	client *redis.Client
	mu     sync.Mutex
	local  map[string]*state
}

// One bounded snapshot per pool keeps the ordering rules identical on both
// backends. Compare the exact bytes before replacing a snapshot. Read-only
// polls do not write. Redis time gives all replicas the same lease clock.
var readPool = redis.NewScript(`
local t = redis.call('TIME')
return {redis.call('GET',KEYS[1]) or '',t[1]*1000+math.floor(t[2]/1000)}
`)
var swapPool = redis.NewScript(`
if (redis.call('GET',KEYS[1]) or '') ~= ARGV[1] then return 0 end
redis.call('SET',KEYS[1],ARGV[2],'EX',120)
return 1
`)

func (b *backend) update(ctx context.Context, p *setting.ConcurrencyPool, op action, req ticket, trace ...*Decision) (result, error) {
	if err := ctx.Err(); err != nil {
		return missing, err
	}
	key := "fairqueue:v1:" + p.Mode + ":" + p.Name
	if b.client == nil {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.local == nil {
			b.local = make(map[string]*state)
		}
		s := b.local[key]
		if s == nil {
			s = &state{}
		}
		result, _ := s.step(p, time.Now().UnixMilli(), op, req, trace...)
		if len(s.Active)+len(s.Waiting) == 0 {
			delete(b.local, key)
		} else {
			b.local[key] = s
		}
		return result, nil
	}
	keys := []string{key}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for {
		v, err := readPool.Run(ctx, b.client, keys).Slice()
		if err != nil {
			return missing, err
		}
		raw := v[0].(string)
		var s state
		if raw != "" {
			if err = common.UnmarshalJsonStr(raw, &s); err != nil {
				return missing, err
			}
		}
		r, dirty := s.step(p, v[1].(int64), op, req, trace...)
		if !dirty {
			return r, nil
		}
		data, err := common.Marshal(s)
		if err != nil {
			return missing, err
		}
		ok, err := swapPool.Run(ctx, b.client, keys, raw, data).Int()
		if err != nil {
			return missing, err
		}
		if ok == 1 {
			return r, nil
		}
		if ctx.Err() != nil {
			return missing, errors.New("concurrency pool update timed out")
		}
	}
}
