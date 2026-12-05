package directory

import (
	"sync"
	"time"
)

// Throttle slows down repeated authentication failures from one client address.
type Throttle struct {
	mu       sync.Mutex
	failures map[string]*failure
	now      func() time.Time
}

type failure struct {
	count int
	until time.Time
	last  time.Time
}

const (
	throttleFree   = 3                // failures before blocking starts
	throttleWindow = 15 * time.Minute // failures older than this are forgotten
	throttleMax    = 15 * time.Minute
)

func NewThrottle() *Throttle {
	return &Throttle{failures: map[string]*failure{}, now: time.Now}
}

// Blocked reports how long the address must wait before trying again.
func (t *Throttle) Blocked(addr string) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	f := t.failures[addr]
	if f == nil {
		return 0
	}
	now := t.now()
	if now.Sub(f.last) > throttleWindow {
		delete(t.failures, addr)
		return 0
	}
	if now.Before(f.until) {
		return f.until.Sub(now)
	}
	return 0
}

func (t *Throttle) Fail(addr string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	f := t.failures[addr]
	if f == nil || now.Sub(f.last) > throttleWindow {
		f = &failure{}
		t.failures[addr] = f
	}
	f.count++
	f.last = now
	if f.count > throttleFree {
		wait := time.Second << min(f.count-throttleFree, 10)
		f.until = now.Add(min(wait, throttleMax))
	}
	if len(t.failures) > 100_000 {
		for k, v := range t.failures {
			if now.Sub(v.last) > throttleWindow {
				delete(t.failures, k)
			}
		}
	}
}

func (t *Throttle) Succeed(addr string) {
	t.mu.Lock()
	delete(t.failures, addr)
	t.mu.Unlock()
}
