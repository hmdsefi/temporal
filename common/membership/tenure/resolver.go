package tenure

import (
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/core/ringcompat"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/primitives"
)

const (
	// minRefreshInterval is how long after a refresh a requested or periodic refresh is
	// skipped, as in Ringpop's resolver.
	minRefreshInterval = 4 * time.Second
	// defaultRefreshInterval is the period of the periodic refresh, as in Ringpop's resolver.
	defaultRefreshInterval = 10 * time.Second
)

var (
	// refreshed is called once at the end of every refresh of a resolver, with the service and
	// the sorted addresses of its host set. It does nothing here; benchmark instrumentation
	// replaces it.
	refreshed = func(service string, addrs []string) {}

	// newPlacement builds the placement of one refresh over the host set. Tests replace it to
	// count constructions.
	newPlacement = func(placement string, replicaPoints int, hosts []core.Member) core.Placement {
		if placement == placementRingcompat {
			return ringcompat.New(replicaPoints, hosts)
		}
		return core.NewRendezvous(hosts)
	}
)

type (
	// resolver is a membership.ServiceResolver for one service over tenure views. Every refresh
	// builds one immutable snapshot from the latest view; every lookup, count and member list
	// reads a single snapshot.
	resolver struct {
		service         primitives.ServiceName
		placement       string
		replicaPoints   int
		logger          log.Logger
		now             func() time.Time
		refreshInterval time.Duration

		snap atomic.Pointer[snapshot]

		// refreshMu guards the fields below and serializes refreshes.
		refreshMu   sync.Mutex
		view        core.View
		lastRefresh time.Time
		timers      map[int64]*time.Timer
		started     bool
		stopped     bool

		listenerMu sync.RWMutex
		listeners  map[string]chan<- *membership.ChangedEvent

		refreshCh chan struct{}
		stopCh    chan struct{}
		wg        sync.WaitGroup
	}

	// snapshot is a resolver's host set at one refresh, with its placement.
	snapshot struct {
		// hosts is the host set in view ID order: the members of the service whose JoinAt to
		// LeaveAt window holds the refresh time, draining or not, one per address.
		hosts     []core.Member
		placement core.Placement
		byAddr    map[string]core.Member
		infos     map[string]membership.HostInfo
		// addrs holds the hosts' addresses, sorted.
		addrs []string
	}
)

var _ membership.ServiceResolver = (*resolver)(nil)

// newResolver returns the resolver of service with an empty host set. placement is
// "rendezvous" (or "") or "ringcompat".
func newResolver(service primitives.ServiceName, placement string, replicaPoints int, logger log.Logger) *resolver {
	r := &resolver{
		service:         service,
		placement:       placement,
		replicaPoints:   replicaPoints,
		logger:          log.With(logger, tag.ComponentServiceResolver, tag.Service(service)),
		now:             time.Now,
		refreshInterval: defaultRefreshInterval,
		timers:          make(map[int64]*time.Timer),
		listeners:       make(map[string]chan<- *membership.ChangedEvent),
		refreshCh:       make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
	}
	r.snap.Store(r.buildSnapshot(nil))
	return r
}

// start starts the periodic and requested refreshes. Views are given with update, before or
// after start.
func (r *resolver) start() {
	r.refreshMu.Lock()
	defer r.refreshMu.Unlock()
	if r.started || r.stopped {
		return
	}
	r.started = true
	r.wg.Add(1)
	go r.refreshLoop()
}

// stop stops every refresh, drops the host set and every listener. It is idempotent.
func (r *resolver) stop() {
	r.refreshMu.Lock()
	if r.stopped {
		r.refreshMu.Unlock()
		return
	}
	r.stopped = true
	for k, t := range r.timers {
		t.Stop()
		delete(r.timers, k)
	}
	r.snap.Store(r.buildSnapshot(nil))
	r.refreshMu.Unlock()

	close(r.stopCh)
	r.wg.Wait()

	r.listenerMu.Lock()
	r.listeners = make(map[string]chan<- *membership.ChangedEvent)
	r.listenerMu.Unlock()
}

// update gives the resolver a new view and refreshes from it.
func (r *resolver) update(v core.View) {
	r.refreshMu.Lock()
	if r.stopped {
		r.refreshMu.Unlock()
		return
	}
	r.view = v
	event := r.refreshLocked()
	r.refreshMu.Unlock()
	r.emit(event)
}

// refresh refreshes from the latest view. A lazy refresh is skipped within
// minRefreshInterval of the last refresh.
func (r *resolver) refresh(lazy bool) {
	r.refreshMu.Lock()
	if r.stopped || (lazy && r.now().Sub(r.lastRefresh) < minRefreshInterval) {
		r.refreshMu.Unlock()
		return
	}
	event := r.refreshLocked()
	r.refreshMu.Unlock()
	r.emit(event)
}

// refreshLocked builds and stores the snapshot of the latest view, schedules a refresh at each
// future JoinAt and LeaveAt of the service's members, calls refreshed, and returns the event
// to send, or nil when no host was added, removed or changed.
func (r *resolver) refreshLocked() *membership.ChangedEvent {
	now := r.now()
	var hosts []core.Member
	seen := make(map[string]bool)
	for _, m := range r.view.Members {
		if m.Meta[roleKey] != string(r.service) {
			continue
		}
		if m.JoinAt.After(now) {
			r.scheduleLocked(m.JoinAt)
		}
		if m.LeaveAt.After(now) {
			r.scheduleLocked(m.LeaveAt)
		}
		if !visible(m, now) || seen[m.Addr] {
			continue
		}
		seen[m.Addr] = true
		hosts = append(hosts, m)
	}
	next := r.buildSnapshot(hosts)
	prev := r.snap.Swap(next)
	r.lastRefresh = now
	refreshed(string(r.service), slices.Clone(next.addrs))
	return diff(prev, next)
}

// buildSnapshot builds the snapshot of hosts, with one placement.
func (r *resolver) buildSnapshot(hosts []core.Member) *snapshot {
	s := &snapshot{
		hosts:     hosts,
		placement: newPlacement(r.placement, r.replicaPoints, hosts),
		byAddr:    make(map[string]core.Member, len(hosts)),
		infos:     make(map[string]membership.HostInfo, len(hosts)),
		addrs:     make([]string, 0, len(hosts)),
	}
	for _, h := range hosts {
		s.byAddr[h.Addr] = h
		s.infos[h.Addr] = membership.NewHostInfoFromAddress(h.Addr)
		s.addrs = append(s.addrs, h.Addr)
	}
	slices.Sort(s.addrs)
	return s
}

// visible reports whether m takes part in placement at now: JoinAt, inclusive, to LeaveAt,
// exclusive, a zero bound being open. Draining is ignored.
func visible(m core.Member, now time.Time) bool {
	return (m.JoinAt.IsZero() || !now.Before(m.JoinAt)) && (m.LeaveAt.IsZero() || now.Before(m.LeaveAt))
}

// scheduleLocked arranges one refresh at t, unless one is arranged already.
func (r *resolver) scheduleLocked(t time.Time) {
	keyNano := t.UnixNano()
	if _, ok := r.timers[keyNano]; ok || r.stopped {
		return
	}
	var fire func()
	fire = func() {
		r.refreshMu.Lock()
		if r.stopped {
			r.refreshMu.Unlock()
			return
		}
		// A timer may fire a little before t by the wall clock: wait for the rest.
		if d := t.Sub(r.now()); d > 0 {
			r.timers[keyNano] = time.AfterFunc(d, fire)
			r.refreshMu.Unlock()
			return
		}
		delete(r.timers, keyNano)
		event := r.refreshLocked()
		r.refreshMu.Unlock()
		r.emit(event)
	}
	r.timers[keyNano] = time.AfterFunc(t.Sub(r.now()), fire)
	r.logger.Debug("Membership will refresh at scheduled event", tag.Timestamp(t))
}

// diff returns the event from prev to next, or nil when nothing changed.
func diff(prev, next *snapshot) *membership.ChangedEvent {
	event := &membership.ChangedEvent{}
	changed := false
	for _, addr := range next.addrs {
		h := next.byAddr[addr]
		old, ok := prev.byAddr[addr]
		switch {
		case !ok:
			event.HostsAdded = append(event.HostsAdded, next.infos[addr])
			changed = true
		case !sameMember(old, h):
			event.HostsChanged = append(event.HostsChanged, next.infos[addr])
			changed = true
		default:
		}
	}
	for _, addr := range prev.addrs {
		if _, ok := next.byAddr[addr]; !ok {
			event.HostsRemoved = append(event.HostsRemoved, prev.infos[addr])
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return event
}

// sameMember reports whether a and b, at one address, carry the same data.
func sameMember(a, b core.Member) bool {
	return a.ID == b.ID && a.Draining == b.Draining && a.JoinAt.Equal(b.JoinAt) &&
		a.LeaveAt.Equal(b.LeaveAt) && maps.Equal(a.Meta, b.Meta)
}

// emit sends event to every listener without blocking.
func (r *resolver) emit(event *membership.ChangedEvent) {
	if event == nil {
		return
	}
	r.listenerMu.RLock()
	defer r.listenerMu.RUnlock()
	for name, ch := range r.listeners {
		select {
		case ch <- event:
		default:
			r.logger.Error("Failed to send listener notification, channel full", tag.ListenerName(name))
		}
	}
}

func (r *resolver) refreshLoop() {
	defer r.wg.Done()
	ticker := time.NewTicker(r.refreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-r.refreshCh:
			r.refresh(true)
		case <-ticker.C:
			r.refresh(true)
		}
	}
}

// RequestRefresh asks for a refresh, which is skipped within 4 s of the last one.
func (r *resolver) RequestRefresh() {
	select {
	case r.refreshCh <- struct{}{}:
	default:
	}
}

// Lookup returns the host that owns key.
func (r *resolver) Lookup(key string) (membership.HostInfo, error) {
	s := r.snap.Load()
	ranked := s.placement.Rank(string(r.service), key, 1)
	if len(ranked) == 0 {
		r.RequestRefresh()
		return nil, membership.ErrInsufficientHosts
	}
	return s.infos[ranked[0].Addr], nil
}

// LookupN returns the first n hosts for key; Lookup's host is the first.
func (r *resolver) LookupN(key string, n int) []membership.HostInfo {
	if n <= 0 {
		return nil
	}
	s := r.snap.Load()
	ranked := s.placement.Rank(string(r.service), key, n)
	if len(ranked) == 0 {
		r.RequestRefresh()
		return nil
	}
	out := make([]membership.HostInfo, len(ranked))
	for i, m := range ranked {
		out[i] = s.infos[m.Addr]
	}
	return out
}

// AddListener adds a listener notified of every change of the host set.
func (r *resolver) AddListener(name string, notifyChannel chan<- *membership.ChangedEvent) error {
	r.listenerMu.Lock()
	defer r.listenerMu.Unlock()
	if _, ok := r.listeners[name]; ok {
		return membership.ErrListenerAlreadyExist
	}
	r.listeners[name] = notifyChannel
	return nil
}

// RemoveListener removes a listener; removing an unknown one does nothing.
func (r *resolver) RemoveListener(name string) error {
	r.listenerMu.Lock()
	defer r.listenerMu.Unlock()
	delete(r.listeners, name)
	return nil
}

// MemberCount returns the number of hosts, draining ones included.
func (r *resolver) MemberCount() int {
	return len(r.snap.Load().hosts)
}

// AvailableMemberCount returns the number of hosts that are not draining.
func (r *resolver) AvailableMemberCount() int {
	n := 0
	for _, h := range r.snap.Load().hosts {
		if !h.Draining {
			n++
		}
	}
	return n
}

// Members returns every host, draining ones included, sorted by address.
func (r *resolver) Members() []membership.HostInfo {
	s := r.snap.Load()
	out := make([]membership.HostInfo, 0, len(s.addrs))
	for _, a := range s.addrs {
		out = append(out, s.infos[a])
	}
	return out
}

// AvailableMembers returns the hosts that are not draining, sorted by address.
func (r *resolver) AvailableMembers() []membership.HostInfo {
	s := r.snap.Load()
	var out []membership.HostInfo
	for _, a := range s.addrs {
		if !s.byAddr[a].Draining {
			out = append(out, s.infos[a])
		}
	}
	return out
}
