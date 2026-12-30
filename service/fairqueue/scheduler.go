package fairqueue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting"
)

var (
	ErrBusy       = errors.New("concurrency pool busy")
	ErrWait       = errors.New("concurrency queue timeout")
	ErrStore      = errors.New("concurrency store unavailable")
	memory        backend
	shadowWorkers = make(chan struct{}, 512)
)

type request struct {
	*backend
	pool    *setting.ConcurrencyPool
	model   string
	channel int
	ticket
}

func (r request) change(ctx context.Context, op action, trace ...*Decision) (result, error) {
	p := r.pool
	if latest := setting.PoolFor(r.model, r.channel); latest != nil && latest.Name == p.Name && latest.Mode == p.Mode {
		p = latest
	}
	return r.update(ctx, p, op, r.ticket, trace...)
}

func (r request) release() {
	if _, err := r.change(context.Background(), leave); err != nil {
		common.SysError("concurrency lease release failed; lease will expire")
	}
}

// Waiters check for grants without holding a Redis connection. A grant belongs
// to the selected ticket, regardless of which waiter polls first.
func (r request) acquire(ctx context.Context, lost func(), trace ...*Decision) (release func(), failure error) {
	d := &Decision{}
	if len(trace) > 0 {
		d = trace[0]
	}
	started := time.Now()
	defer func() {
		if failure != errReconfigure {
			d.finish(r, started, failure)
		}
	}()
	status, err := r.change(ctx, join, d)
	if err == nil {
		observeJoin(r.pool, d, status)
	}
	if status == full && err == nil {
		return nil, ErrBusy
	}
	if err != nil || ctx.Err() != nil {
		r.release()
		return nil, errorsOrCancel(ctx)
	}
	if status == queued {
		d.Queued = true
		timer := time.NewTimer(time.Duration(r.pool.Wait) * time.Second)
		defer timer.Stop()
		ticker := time.NewTicker(150 * time.Millisecond)
		defer ticker.Stop()
		for status == queued {
			select {
			case <-ctx.Done():
				r.release()
				return nil, ctx.Err()
			case <-timer.C:
				r.release()
				return nil, ErrWait
			case <-ticker.C:
				p := setting.PoolFor(r.model, r.channel)
				if p == nil || p.Name != r.pool.Name || p.Mode != r.pool.Mode {
					r.release()
					return nil, errReconfigure
				}
				status, err = r.change(ctx, check, d)
				if err != nil {
					r.release()
					return nil, errorsOrCancel(ctx)
				}
				if status == missing {
					return nil, ErrWait
				}
			}
		}
	}
	if ctx.Err() != nil {
		r.release()
		return nil, ctx.Err()
	}
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if st, err := r.change(context.Background(), renew); err != nil || st != granted {
					record(r, "lost", nil)
					common.SysError("concurrency lease lost")
					lost()
					return
				}
			}
		}
	}()
	return sync.OnceFunc(func() { close(done); <-stopped; r.release() }), nil
}

var errReconfigure = errors.New("concurrency pool changed")

func errorsOrCancel(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return ErrStore
}

// Lease follows a single logical request. Attempts are sequential. A retry
// keeps its slot in the same pool, but never waits while holding another pool.
type Lease struct {
	pool     *setting.ConcurrencyPool
	release  func()
	decision *Decision
}

func (l *Lease) Release() {
	if l.release != nil {
		l.release()
	}
	*l = Lease{}
}

func (l *Lease) Enforced() bool { return l.pool != nil && l.pool.Mode == "enforce" }

func (l *Lease) Select(ctx context.Context, model string, channel, user int, lost func()) error {
	for {
		p := setting.PoolFor(model, channel)
		if p != nil && l.pool != nil && p.Name == l.pool.Name && p.Mode == l.pool.Mode {
			return ctx.Err()
		}
		l.Release()
		if p == nil || p.Mode == "off" {
			return nil
		}
		b := &memory
		if common.RedisEnabled {
			if common.RDB == nil {
				record(request{pool: p, ticket: ticket{User: user}}, "unavailable", nil)
				if p.Mode == "shadow" {
					return nil
				}
				return ErrStore
			}
			b = &backend{client: common.RDB}
		}
		r := request{b, p, model, channel, ticket{ID: common.GetUUID(), User: user}}
		if p.Mode == "shadow" {
			l.pool, l.release = p, r.observe()
			return nil
		}
		d := &Decision{}
		release, err := r.acquire(ctx, lost, d)
		if err == errReconfigure {
			continue
		}
		if err == nil {
			l.pool, l.release, l.decision = p, release, d
		}
		return err
	}
}

// Replay the observed service duration after a simulated grant. Shadow work
// runs in a separate namespace and must never delay or reject live requests.
func (r request) observe() func() {
	select {
	case shadowWorkers <- struct{}{}:
	default:
		record(r, "skipped", nil)
		common.SysError("concurrency shadow sample skipped")
		return func() {}
	}
	start := time.Now()
	duration := make(chan time.Duration, 1)
	go func() {
		defer func() { <-shadowWorkers }()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		release, err := r.acquire(ctx, cancel)
		wait := time.Since(start)
		outcome := "granted"
		if err != nil {
			outcome = err.Error()
		} else {
			defer release()
		}
		common.SysLog(fmt.Sprintf("concurrency shadow pool=%s outcome=%q wait_ms=%d", r.pool.Name, outcome, wait.Milliseconds()))
		if err != nil {
			return
		}
		select {
		case d := <-duration:
			// The hypothetical request ends at grant time plus service duration.
			timer := time.NewTimer(d + wait - time.Since(start))
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
			}
		case <-ctx.Done():
		}
	}()
	return sync.OnceFunc(func() { duration <- time.Since(start) })
}
