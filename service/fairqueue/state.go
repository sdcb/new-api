// Package fairqueue shares a bounded number of relay slots across users.
package fairqueue

import (
	"slices"
	"time"

	"github.com/QuantumNous/new-api/setting"
)

const leaseMS = int64(30 * time.Second / time.Millisecond)

type ticket struct {
	ID       string
	User     int
	Until    int64
	Reserved bool `json:",omitempty"`
}
type state struct {
	Active  []ticket
	Waiting []ticket
}
type action int

const (
	join action = iota
	check
	renew
	leave
)

type result int

const (
	missing result = iota
	granted
	queued
	full
)

func (s *state) step(p *setting.ConcurrencyPool, now int64, op action, req ticket, trace ...*Decision) (result, bool) {
	// Leases are pruned on access. A process that disappears cannot retain a slot.
	expired := func(t ticket) bool { return t.Until <= now || op == leave && t.ID == req.ID }
	before := len(s.Active) + len(s.Waiting)
	s.Active = slices.DeleteFunc(s.Active, expired)
	s.Waiting = slices.DeleteFunc(s.Waiting, expired)
	dirty := before != len(s.Active)+len(s.Waiting)
	counts := make(map[int]int)
	for i, t := range s.Active {
		counts[t.User]++
		if op == renew && t.ID == req.ID {
			s.Active[i].Until = now + leaseMS
			dirty = true
		}
	}
	// Rotate ties by user. For a user with several waiting calls only their oldest
	// call can win. Never revoke a slot when another user joins or limits shrink.
	for len(s.Waiting) > 0 && len(s.Active) < p.Limit {
		best := 0
		for i, t := range s.Waiting {
			if counts[t.User] < counts[s.Waiting[best].User] {
				best = i
			}
		}
		next := s.Waiting[best]
		if len(s.Active) >= p.Target && counts[next.User] >= p.Reserve {
			break
		}
		s.Waiting = slices.Delete(s.Waiting, best, best+1)
		// Move this user's remaining calls behind other users without
		// disturbing FIFO order within either group.
		if len(s.Waiting) > 1 {
			others := make([]ticket, 0, len(s.Waiting))
			for _, t := range s.Waiting {
				if t.User != next.User {
					others = append(others, t)
				}
			}
			for _, t := range s.Waiting {
				if t.User == next.User {
					others = append(others, t)
				}
			}
			s.Waiting = others
		}
		next.Reserved = len(s.Active) >= p.Target
		next.Until = now + leaseMS
		s.Active = append(s.Active, next)
		counts[next.User]++
		dirty = true
	}
	var d *Decision
	if len(trace) > 0 {
		d = trace[0]
	}
	if d != nil && op == join {
		*d = Decision{Active: len(s.Active), Waiting: len(s.Waiting), UserActive: counts[req.User]}
	}
	if op == leave {
		return missing, dirty
	}
	for _, t := range s.Active {
		if t.ID == req.ID {
			if d != nil {
				d.Reserved = t.Reserved
			}
			return granted, dirty
		}
	}
	waiting := 0
	for _, t := range s.Waiting {
		if t.ID == req.ID {
			return queued, dirty
		}
		if t.User == req.User {
			waiting++
		}
	}
	if op != join {
		return missing, dirty
	}
	if len(s.Active) < p.Target || (len(s.Active) < p.Limit && counts[req.User] < p.Reserve) {
		req.Reserved = len(s.Active) >= p.Target
		if d != nil {
			d.Reserved = req.Reserved
		}
		req.Until = now + leaseMS
		s.Active = append(s.Active, req)
		return granted, true
	}
	if waiting >= p.PerUser || len(s.Waiting) >= p.MaxQueue {
		if d != nil {
			d.UserFull = waiting >= p.PerUser
		}
		return full, dirty
	}
	req.Until = now + int64(p.Wait)*1000
	s.Waiting = append(s.Waiting, req)
	return queued, true
}
