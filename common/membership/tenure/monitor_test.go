package tenure

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/hashicorp/memberlist"
	tenureapi "github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/gossip"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/ringpop-go/hashring"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/await"
	testxfreeport "go.temporal.io/testx/freeport"
)

var placements = []string{placementRendezvous, placementRingcompat}

// fastTimings makes gossip converge and detect failures quickly in tests.
func fastTimings(c *memberlist.Config) {
	c.ProbeInterval = 100 * time.Millisecond
	c.ProbeTimeout = 50 * time.Millisecond
	c.GossipInterval = 20 * time.Millisecond
	c.SuspicionMult = 2
	c.PushPullInterval = 500 * time.Millisecond
	c.GossipToTheDeadTime = 500 * time.Millisecond
	c.TCPTimeout = 500 * time.Millisecond
	c.DeadNodeReclaimTime = 100 * time.Millisecond
}

var (
	usedPortsMu sync.Mutex
	usedPorts   = map[int]bool{}
)

// freeGossipPort returns a port of 127.0.0.1 free for both TCP and UDP, as gossip listens on
// both, and never the same port twice in a test binary.
func freeGossipPort(t *testing.T) int {
	t.Helper()
	usedPortsMu.Lock()
	defer usedPortsMu.Unlock()
	for range 100 {
		port := testxfreeport.MustGetFreePort()
		if usedPorts[port] {
			continue
		}
		udp, err := net.ListenPacket("udp", "127.0.0.1:"+strconv.Itoa(port))
		if err != nil {
			continue
		}
		_ = udp.Close()
		usedPorts[port] = true
		return port
	}
	require.FailNow(t, "no free gossip port")
	return 0
}

// testHost is one host of a test cluster: a monitor on gossip membership on 127.0.0.1, whose
// service address is its gossip address.
type testHost struct {
	service primitives.ServiceName
	addr    string
	m       tenureapi.Membership
	mon     *monitor
}

type testHostOptions struct {
	services   config.ServicePortMap // the services with resolvers; default: the host's own
	joinTime   time.Time
	logger     log.Logger
	wrap       func(tenureapi.Membership) tenureapi.Membership
	maxJoin    time.Duration
	replicaPts int
}

// newTestHost returns a host of service on a free port that joins through seeds (none:
// itself), with gossip label cluster.
func newTestHost(t *testing.T, service primitives.ServiceName, cluster, placement string, seeds []string, o testHostOptions) *testHost {
	t.Helper()
	port := freeGossipPort(t)
	addr := "127.0.0.1:" + strconv.Itoa(port)
	if len(seeds) == 0 {
		seeds = []string{addr}
	}
	gm, err := gossip.Members(gossip.Config{
		BindAddr:       addr,
		AdvertiseAddr:  addr,
		Seeds:          seeds,
		Profile:        gossip.Local,
		Cluster:        cluster,
		RetryInterval:  50 * time.Millisecond,
		RejoinInterval: 200 * time.Millisecond,
		Tune:           fastTimings,
	})
	require.NoError(t, err)
	var m tenureapi.Membership = gm
	if o.wrap != nil {
		m = o.wrap(m)
	}
	services := o.services
	if services == nil {
		services = config.ServicePortMap{service: port}
	}
	logger := o.logger
	if logger == nil {
		logger = log.NewTestLogger()
	}
	maxJoin := o.maxJoin
	if maxJoin == 0 {
		maxJoin = 2 * time.Second
	}
	rp := o.replicaPts
	if rp == 0 {
		rp = 100
	}
	self := core.Member{
		ID:   string(service) + "@" + addr,
		Addr: addr,
		Meta: map[string]string{roleKey: string(service), portKey: strconv.Itoa(port)},
		Slot: -1,
	}
	h := &testHost{service: service, addr: addr, m: m}
	h.mon = newMonitor(service, services, self, m, placement, rp, maxJoin, o.joinTime, logger)
	t.Cleanup(h.mon.Stop)
	return h
}

// testCluster is a gossip test cluster of monitors, as Ringpop's test cluster.
type testCluster struct {
	hosts     []*testHost
	hostAddrs []string
	label     string
}

// newTestCluster starts size hosts of service that join through the first; host i joins at
// joinTimes[i] when given, and is evicted before Start when evictBeforeStart[i].
func newTestCluster(t *testing.T, size int, service primitives.ServiceName, placement string, joinTimes []time.Time, evictBeforeStart []bool) *testCluster {
	t.Helper()
	c := &testCluster{label: fmt.Sprintf("tenure-test-%08x", rand.Uint32())}
	var seeds []string
	for i := range size {
		var o testHostOptions
		if i < len(joinTimes) {
			o.joinTime = joinTimes[i]
		}
		h := newTestHost(t, service, c.label, placement, seeds, o)
		if i == 0 {
			seeds = []string{h.addr}
		}
		c.hosts = append(c.hosts, h)
		c.hostAddrs = append(c.hostAddrs, h.addr)
		if i < len(evictBeforeStart) && evictBeforeStart[i] {
			require.NoError(t, h.mon.EvictSelf())
		}
		h.mon.Start()
		if (i >= len(evictBeforeStart) || !evictBeforeStart[i]) && o.joinTime.IsZero() {
			// The first view reaches the resolvers before Start returns.
			r, err := h.mon.GetResolver(service)
			require.NoError(t, err)
			require.Contains(t, memberAddrs(r), h.addr)
		}
	}
	return c
}

func (c *testCluster) seed() string { return c.hostAddrs[0] }

func (c *testCluster) stop() {
	for _, h := range c.hosts {
		h.mon.Stop()
	}
}

func memberAddrs(r membership.ServiceResolver) []string {
	return addrsOf(r.Members())
}

func waitMembers(t *testing.T, r membership.ServiceResolver, want []string) {
	t.Helper()
	want = slices.Sorted(slices.Values(want))
	await.RequireTrue(t, func() bool { return slices.Equal(memberAddrs(r), want) }, 15*time.Second, 20*time.Millisecond)
}

func drainChannel[T any](ch <-chan T) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

func forPlacements(t *testing.T, f func(t *testing.T, placement string)) {
	for _, p := range placements {
		t.Run(p, func(t *testing.T) { f(t, p) })
	}
}

// The tests from TestMonitor to TestCompareMembersWithDraining port Ringpop's monitor tests
// (common/membership/ringpop/monitor_test.go) to tenure gossip, for both placements: AT-TMP-06.

func TestMonitor(t *testing.T) {
	forPlacements(t, func(t *testing.T, placement string) {
		service := primitives.HistoryService
		c := newTestCluster(t, 3, service, placement, nil, nil)
		rpm := c.hosts[0].mon

		listenCh := make(chan *membership.ChangedEvent, 5)
		r, err := rpm.GetResolver(service)
		require.NoError(t, err)
		require.NoError(t, r.AddListener("test-listener", listenCh))

		host, err := r.Lookup("key")
		require.NoError(t, err)
		require.NotNil(t, host)

		await.RequireTrue(t, func() bool {
			return len(r.Members()) == 3 && len(r.AvailableMembers()) == 3
		}, 10*time.Second, 100*time.Millisecond)

		// Force refresh now and drain the notification channel.
		r.(*resolver).refresh(false)
		drainChannel(listenCh)

		t.Log("Killing host 1")
		c.hosts[1].mon.Stop()

		timer := time.NewTimer(time.Minute)
		defer timer.Stop()
		select {
		case e := <-listenCh:
			require.Len(t, e.HostsRemoved, 1)
			require.Equal(t, c.hostAddrs[1], e.HostsRemoved[0].GetAddress())
			require.Nil(t, e.HostsAdded)
			require.Nil(t, e.HostsChanged)
		case <-timer.C:
			require.Fail(t, "timed out waiting for the removal")
		}

		for k := range 10 {
			host, err = r.Lookup(fmt.Sprintf("key%d", k))
			require.NoError(t, err)
			require.NotEqual(t, c.hostAddrs[1], host.GetAddress(), "key assigned to a dead host")
			hosts := r.LookupN(fmt.Sprintf("key%d", k), 1)
			require.Len(t, hosts, 1)
			require.Equal(t, host.GetAddress(), hosts[0].GetAddress())
		}
		require.Len(t, r.Members(), 2)
		require.Len(t, r.AvailableMembers(), 2)

		t.Log("Draining host 2")
		require.NoError(t, c.hosts[2].mon.SetDraining(true))
		select {
		case e := <-listenCh:
			require.Nil(t, e.HostsRemoved)
			require.Nil(t, e.HostsAdded)
			require.Len(t, e.HostsChanged, 1)
			require.Equal(t, c.hostAddrs[2], e.HostsChanged[0].GetAddress())
		case <-timer.C:
			require.Fail(t, "timed out waiting for the drain")
		}
		require.Len(t, r.Members(), 2)
		require.Len(t, r.AvailableMembers(), 1)

		require.NoError(t, r.RemoveListener("test-listener"))
		c.stop()
	})
}

func TestScheduledUpdates(t *testing.T) {
	forPlacements(t, func(t *testing.T, placement string) {
		service := primitives.MatchingService
		// These are only accurate to the start of the second, so they're effectively rounded
		// down if we start mid-second.
		start := time.Now()
		joinTimes := []time.Time{start.Add(2 * time.Second), {}, start.Add(4 * time.Second)}
		c := newTestCluster(t, 3, service, placement, joinTimes, nil)

		r, err := c.hosts[rand.IntN(3)].mon.GetResolver(service)
		require.NoError(t, err)

		// We should see only 1 first, then 0 and 1, then 0, 1 and 2.
		waitMembers(t, r, []string{c.hostAddrs[1]})
		waitMembers(t, r, []string{c.hostAddrs[0], c.hostAddrs[1]})
		require.Greater(t, time.Since(start), time.Second)
		waitMembers(t, r, c.hostAddrs)
		require.Greater(t, time.Since(start), 3*time.Second)

		// Now remove two at scheduled times: 1 disappears, then 0.
		r, err = c.hosts[rand.IntN(3)].mon.GetResolver(service)
		require.NoError(t, err)
		start = time.Now()
		_, err = c.hosts[1].mon.EvictSelfAt(start.Add(2 * time.Second))
		require.NoError(t, err)
		_, err = c.hosts[0].mon.EvictSelfAt(start.Add(4 * time.Second))
		require.NoError(t, err)

		waitMembers(t, r, []string{c.hostAddrs[0], c.hostAddrs[2]})
		require.Greater(t, time.Since(start), time.Second)
		waitMembers(t, r, []string{c.hostAddrs[2]})
		require.Greater(t, time.Since(start), 3*time.Second)
		c.stop()
	})
}

func TestEvictBeforeStart(t *testing.T) {
	forPlacements(t, func(t *testing.T, placement string) {
		service := primitives.HistoryService
		// Host 2 is evicted (its process began shutting down) before its monitor started.
		c := newTestCluster(t, 3, service, placement, nil, []bool{false, false, true})
		defer c.stop()

		r, err := c.hosts[0].mon.GetResolver(service)
		require.NoError(t, err)
		await.RequireTrue(t, func() bool { return len(r.Members()) == 2 }, 10*time.Second, 100*time.Millisecond)
		// Host 2 must never show up; give it time to propagate if it (incorrectly) joined.
		time.Sleep(2 * time.Second) //nolint:forbidigo
		require.ElementsMatch(t, c.hostAddrs[:2], memberAddrs(r))

		// The evicted monitor never finishes initializing.
		waitCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, c.hosts[2].mon.WaitUntilInitialized(waitCtx), context.DeadlineExceeded)
		ctx := context.Background()

		// The evicted host's membership was never joined (or left): it still answers Watch.
		views, err := c.hosts[2].m.Watch(ctx)
		require.NoError(t, err, "an evicted monitor does not touch its membership")
		<-views

		// Evicting again is still a no-op success.
		require.NoError(t, c.hosts[2].mon.EvictSelf())
		waitTime, err := c.hosts[2].mon.EvictSelfAt(time.Now().Add(5 * time.Second))
		require.NoError(t, err)
		require.Zero(t, waitTime)
	})
}

// gatedMembership blocks Join until release is called or its context ends, so that tests can
// act on a monitor while Start is joining.
type gatedMembership struct {
	tenureapi.Membership
	entered     chan struct{}
	enteredOnce sync.Once
	gate        chan struct{}
	releaseOnce sync.Once
}

func newGated(m tenureapi.Membership) *gatedMembership {
	return &gatedMembership{Membership: m, entered: make(chan struct{}), gate: make(chan struct{})}
}

func (g *gatedMembership) Join(ctx context.Context, self core.Member) error {
	g.enteredOnce.Do(func() { close(g.entered) })
	select {
	case <-g.gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	return g.Membership.Join(ctx, self)
}

func (g *gatedMembership) Propagation() time.Duration {
	return g.Membership.(tenureapi.PropagationEstimator).Propagation()
}

func (g *gatedMembership) LeaveAt(ctx context.Context, t time.Time) error {
	return g.Membership.(tenureapi.LeaveScheduler).LeaveAt(ctx, t)
}

func (g *gatedMembership) release() { g.releaseOnce.Do(func() { close(g.gate) }) }

// fatalRecordingLogger records Fatal calls instead of exiting the process. Like a real Fatal,
// it does not return: it ends the calling goroutine.
type fatalRecordingLogger struct {
	log.Logger
	fatals atomic.Int32
}

func (l *fatalRecordingLogger) Fatal(msg string, tags ...tag.Tag) {
	l.fatals.Add(1)
	l.Error(msg, tags...)
	runtime.Goexit()
}

func newGatedHost(t *testing.T, c *testCluster, service primitives.ServiceName, placement string, logger log.Logger) (*testHost, *gatedMembership) {
	var gated *gatedMembership
	h := newTestHost(t, service, c.label, placement, []string{c.seed()}, testHostOptions{
		logger: logger,
		wrap: func(m tenureapi.Membership) tenureapi.Membership {
			gated = newGated(m)
			return gated
		},
	})
	t.Cleanup(gated.release)
	return h, gated
}

func waitForChannel(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		require.FailNow(t, msg)
	}
}

func TestEvictDuringBootstrap(t *testing.T) {
	forPlacements(t, func(t *testing.T, placement string) {
		service := primitives.HistoryService
		c := newTestCluster(t, 2, service, placement, nil, nil)
		defer c.stop()

		r0, err := c.hosts[0].mon.GetResolver(service)
		require.NoError(t, err)
		waitMembers(t, r0, c.hostAddrs)
		events := make(chan *membership.ChangedEvent, 10)
		require.NoError(t, r0.AddListener("evict-during-bootstrap", events))

		logger := &fatalRecordingLogger{Logger: log.NewTestLogger()}
		h, gated := newGatedHost(t, c, service, placement, logger)
		startDone := make(chan struct{})
		go func() {
			defer close(startDone)
			h.mon.Start()
		}()

		// Evict while Start is joining, then let the join go on.
		waitForChannel(t, gated.entered, "Start never reached Join")
		evictErr := h.mon.EvictSelf()
		gated.release()
		waitForChannel(t, startDone, "Start did not return")

		r := r0
		// The evicted host must never show up; give it time to propagate if it (incorrectly)
		// joined.
		time.Sleep(2 * time.Second) //nolint:forbidigo
		addrs := memberAddrs(r)
		require.ElementsMatch(t, c.hostAddrs, addrs)
		require.NotContains(t, addrs, h.addr)
		reachable, err := c.hosts[0].mon.GetReachableMembers()
		require.NoError(t, err)
		require.NotContains(t, reachable, h.addr)

		require.NoError(t, evictErr)
		require.Zero(t, logger.fatals.Load())
		select {
		case e := <-events:
			require.Failf(t, "the evicted host showed up", "%v", eventString(e))
		default:
		}
	})
}

func TestStopDuringBootstrap(t *testing.T) {
	forPlacements(t, func(t *testing.T, placement string) {
		service := primitives.HistoryService
		c := newTestCluster(t, 2, service, placement, nil, nil)
		defer c.stop()

		logger := &fatalRecordingLogger{Logger: log.NewTestLogger()}
		h, gated := newGatedHost(t, c, service, placement, logger)
		startDone := make(chan struct{})
		go func() {
			defer close(startDone)
			h.mon.Start()
		}()

		// Stop while Start is joining: Start returns promptly and cleanly.
		waitForChannel(t, gated.entered, "Start never reached Join")
		h.mon.Stop()
		waitForChannel(t, startDone, "Start did not return after Stop")
		require.Zero(t, logger.fatals.Load())
	})
}

func TestStopEvictsSelf(t *testing.T) {
	forPlacements(t, func(t *testing.T, placement string) {
		service := primitives.HistoryService
		c := newTestCluster(t, 3, service, placement, nil, nil)
		defer c.stop()

		r, err := c.hosts[0].mon.GetResolver(service)
		require.NoError(t, err)
		await.RequireTrue(t, func() bool { return len(r.Members()) == 3 }, 10*time.Second, 100*time.Millisecond)

		// Stop host 2 without evicting it first: peers drop it through its leave, well before
		// failure detection would.
		c.hosts[2].mon.Stop()
		await.RequireTrue(t, func() bool { return len(r.Members()) == 2 }, 3*time.Second, 100*time.Millisecond)
		require.NotContains(t, memberAddrs(r), c.hostAddrs[2])
	})
}

func TestCompareMembers(t *testing.T) {
	verifyMemberDiff(t, []string{}, []string{"a"}, []string{"+a"})
	verifyMemberDiff(t, []string{}, []string{"a", "b"}, []string{"+a", "+b"})
	verifyMemberDiff(t, []string{"a"}, []string{"a", "b"}, []string{"+b"})
	verifyMemberDiff(t, []string{}, []string{}, nil)
	verifyMemberDiff(t, []string{"a"}, []string{"a"}, nil)
	verifyMemberDiff(t, []string{"a"}, []string{}, []string{"-a"})
	verifyMemberDiff(t, []string{"a", "b"}, []string{}, []string{"-a", "-b"})
	verifyMemberDiff(t, []string{"a", "b"}, []string{"a", "b"}, nil)
	verifyMemberDiff(t, []string{"a", "b", "c"}, []string{"b", "d", "e"}, []string{"+d", "+e", "-a", "-c"})
}

func diffMembers(addrs []string) []core.Member {
	out := make([]core.Member, len(addrs))
	for i, a := range addrs {
		out[i] = core.Member{ID: a, Addr: a, Slot: -1}
	}
	return out
}

func verifyMemberDiff(t *testing.T, curr, next, expectedDiff []string) {
	t.Helper()
	for _, placement := range placements {
		r := newResolver(primitives.HistoryService, placement, 100, log.NewNoopLogger())
		prev := r.buildSnapshot(diffMembers(curr))
		s := r.buildSnapshot(diffMembers(next))
		event := diff(prev, s)
		require.ElementsMatch(t, next, s.addrs)
		require.Equal(t, expectedDiff != nil, event != nil)
		if event != nil {
			require.ElementsMatch(t, expectedDiff, eventString(event))
		}
	}
}

func TestCompareMembersWithDraining(t *testing.T) {
	for _, placement := range placements {
		r := newTestResolver(t, primitives.HistoryService, placement)
		abc := diffMembers([]string{"a", "b", "c"})
		for i := range abc {
			abc[i].Meta = map[string]string{roleKey: string(primitives.HistoryService)}
		}
		r.update(core.View{Version: 1, Members: abc})
		events := make(chan *membership.ChangedEvent, 1)
		require.NoError(t, r.AddListener("l", events))

		draining := slices.Clone(abc)
		draining[1].Draining = true
		r.update(core.View{Version: 2, Members: draining})
		requireEvent(t, events, "~b")
		require.Len(t, r.Members(), 3)
		require.Len(t, r.AvailableMembers(), 2)
	}
}

// TestEvictSelfAt checks AT-TMP-07: EvictSelfAt leaves at once for a time in the past or 15 s
// or more ahead; otherwise it sets LeaveAt at the whole second, leaves after the time plus the
// jittered propagation time, and returns that wait plus the propagation time.
func TestEvictSelfAt(t *testing.T) {
	forPlacements(t, func(t *testing.T, placement string) {
		service := primitives.HistoryService
		c := newTestCluster(t, 5, service, placement, nil, nil)
		defer c.stop()
		r, err := c.hosts[0].mon.GetResolver(service)
		require.NoError(t, err)
		waitMembers(t, r, c.hostAddrs)
		reachable := func() []string {
			addrs, err := c.hosts[0].mon.GetReachableMembers()
			require.NoError(t, err)
			return addrs
		}

		// In the past: leaves at once.
		d, err := c.hosts[4].mon.EvictSelfAt(time.Now().Add(-time.Second))
		require.NoError(t, err)
		require.Zero(t, d)
		await.RequireTrue(t, func() bool { return !slices.Contains(reachable(), c.hostAddrs[4]) }, 3*time.Second, 20*time.Millisecond)

		// 15 s or more ahead: leaves at once.
		d, err = c.hosts[3].mon.EvictSelfAt(time.Now().Add(16 * time.Second))
		require.NoError(t, err)
		require.Zero(t, d)
		await.RequireTrue(t, func() bool { return !slices.Contains(reachable(), c.hostAddrs[3]) }, 3*time.Second, 20*time.Millisecond)

		// 2.5 s ahead: LeaveAt at the whole second, then a leave.
		h := c.hosts[2]
		p := h.mon.ApproximateMaxPropagationTime()
		require.Positive(t, p)
		asOf := time.Now().Add(2500 * time.Millisecond)
		before := time.Now()
		d, err = h.mon.EvictSelfAt(asOf)
		after := time.Now()
		require.NoError(t, err)
		minWait := asOf.Sub(after) + time.Duration(0.8*float64(p)) + p
		maxWait := asOf.Sub(before) + time.Duration(1.2*float64(p)) + p
		require.GreaterOrEqual(t, d, minWait)
		require.LessOrEqual(t, d, maxWait)

		wantLeaveAt := time.Unix(asOf.Unix(), 0)
		await.RequireTrue(t, func() bool {
			c.hosts[0].mon.viewMu.Lock()
			defer c.hosts[0].mon.viewMu.Unlock()
			for _, m := range c.hosts[0].mon.view.Members {
				if m.Addr == h.addr {
					return m.LeaveAt.Equal(wantLeaveAt)
				}
			}
			return false
		}, 3*time.Second, 20*time.Millisecond)
		waitMembers(t, r, c.hostAddrs[:2])
		require.False(t, time.Now().Before(wantLeaveAt), "placed until LeaveAt")
		require.Contains(t, reachable(), h.addr, "still a member until it leaves")
		await.RequireTrue(t, func() bool { return !slices.Contains(reachable(), h.addr) }, d+3*time.Second, 20*time.Millisecond)
		require.False(t, time.Now().Before(asOf.Add(time.Duration(0.8*float64(p)))), "leaves after the time and the jittered propagation")

		// Not joined: nothing to do, and the host never joins.
		idle := newTestHost(t, service, c.label, placement, []string{c.seed()}, testHostOptions{})
		d, err = idle.mon.EvictSelfAt(time.Now().Add(2 * time.Second))
		require.NoError(t, err)
		require.Zero(t, d)
		idle.mon.Start()
		require.NotContains(t, reachable(), idle.addr)
	})
}

// TestDrainingStaysPlaced checks AT-TMP-09: a draining host stays placed on every host, and is
// left out only of the available members.
func TestDrainingStaysPlaced(t *testing.T) {
	forPlacements(t, func(t *testing.T, placement string) {
		service := primitives.MatchingService
		c := newTestCluster(t, 3, service, placement, nil, nil)
		defer c.stop()
		require.NoError(t, c.hosts[2].mon.SetDraining(true))
		for _, h := range c.hosts {
			r, err := h.mon.GetResolver(service)
			require.NoError(t, err)
			await.RequireTrue(t, func() bool { return r.AvailableMemberCount() == 2 }, 10*time.Second, 20*time.Millisecond)
			require.Equal(t, 3, r.MemberCount())
			require.Equal(t, slices.Sorted(slices.Values(c.hostAddrs)), memberAddrs(r))
			require.NotContains(t, addrsOf(r.AvailableMembers()), c.hostAddrs[2])
			requirePlacement(t, r, service, placement, c.hostAddrs)
		}
	})
}

// requirePlacement checks that r places 1,000 keys over addrs as the placement does: as Ringpop's
// hashring for ringcompat, as core.Rank for rendezvous.
func requirePlacement(t *testing.T, r membership.ServiceResolver, service primitives.ServiceName, placement string, addrs []string) {
	t.Helper()
	ring := hashring.New(farm.Fingerprint32, 100)
	var members []core.Member
	for _, a := range addrs {
		ring.AddMembers(ringpopMember(a))
		members = append(members, testMember(service, a))
	}
	owners := map[string]bool{}
	for i := range 1000 {
		key := strconv.Itoa(i)
		got := addrsOf(r.LookupN(key, 2))
		var want []string
		if placement == placementRingcompat {
			want = ring.LookupN(key, 2)
		} else {
			for _, m := range core.Rank(string(service), key, members, 2) {
				want = append(want, m.Addr)
			}
		}
		require.Equal(t, want, got, "key %q", key)
		owners[got[0]] = true
	}
	require.Len(t, owners, len(addrs), "every host owns keys")
}

// TestGossipPlacement checks AT-TMP-08 on three converged gossip hosts: every host places every
// key alike, and as the placement does.
func TestGossipPlacement(t *testing.T) {
	forPlacements(t, func(t *testing.T, placement string) {
		service := primitives.HistoryService
		c := newTestCluster(t, 3, service, placement, nil, nil)
		defer c.stop()
		for _, h := range c.hosts {
			r, err := h.mon.GetResolver(service)
			require.NoError(t, err)
			waitMembers(t, r, c.hostAddrs)
			requirePlacement(t, r, service, placement, c.hostAddrs)
		}
	})
}

// TestGossipListeners checks AT-TMP-10 on gossip hosts: a host joining, draining and leaving
// each gives one event to every listener.
func TestGossipListeners(t *testing.T) {
	forPlacements(t, func(t *testing.T, placement string) {
		service := primitives.HistoryService
		c := newTestCluster(t, 2, service, placement, nil, nil)
		defer c.stop()
		r, err := c.hosts[0].mon.GetResolver(service)
		require.NoError(t, err)
		waitMembers(t, r, c.hostAddrs)
		l1 := make(chan *membership.ChangedEvent, 5)
		l2 := make(chan *membership.ChangedEvent, 5)
		require.NoError(t, r.AddListener("l1", l1))
		require.NoError(t, r.AddListener("l2", l2))
		require.ErrorIs(t, r.AddListener("l1", l1), membership.ErrListenerAlreadyExist)

		next := func(ch chan *membership.ChangedEvent) []string {
			select {
			case e := <-ch:
				return eventString(e)
			case <-time.After(10 * time.Second):
				require.FailNow(t, "no event")
				return nil
			}
		}
		h := newTestHost(t, service, c.label, placement, []string{c.seed()}, testHostOptions{})
		h.mon.Start()
		require.Equal(t, []string{"+" + h.addr}, next(l1))
		require.Equal(t, []string{"+" + h.addr}, next(l2))
		require.NoError(t, h.mon.SetDraining(true))
		require.Equal(t, []string{"~" + h.addr}, next(l1))
		require.Equal(t, []string{"~" + h.addr}, next(l2))
		require.NoError(t, h.mon.EvictSelf())
		require.Equal(t, []string{"-" + h.addr}, next(l1))
		require.Equal(t, []string{"-" + h.addr}, next(l2))
	})
}

// TestPropagation checks AT-TMP-12: the monitor's propagation time is the membership's.
func TestPropagation(t *testing.T) {
	c := newTestCluster(t, 3, primitives.HistoryService, placementRendezvous, nil, nil)
	defer c.stop()
	r, err := c.hosts[0].mon.GetResolver(primitives.HistoryService)
	require.NoError(t, err)
	waitMembers(t, r, c.hostAddrs)
	for _, h := range c.hosts {
		want := h.m.(tenureapi.PropagationEstimator).Propagation()
		require.Positive(t, want)
		require.Equal(t, want, h.mon.ApproximateMaxPropagationTime())
	}
}

// TestReachableMembersAndResolvers checks AT-TMP-13's first two parts: every monitor has a
// resolver for each service and lists every member of every service as reachable.
func TestReachableMembersAndResolvers(t *testing.T) {
	label := fmt.Sprintf("tenure-test-%08x", rand.Uint32())
	services := []primitives.ServiceName{primitives.FrontendService, primitives.HistoryService, primitives.MatchingService}
	ports := config.ServicePortMap{}
	for _, s := range services {
		ports[s] = 7000 // the resolvers place by each member's own address
	}
	var hosts []*testHost
	var seeds []string
	for _, s := range services {
		h := newTestHost(t, s, label, placementRingcompat, seeds, testHostOptions{services: ports})
		if seeds == nil {
			seeds = []string{h.addr}
		}
		h.mon.Start()
		hosts = append(hosts, h)
	}
	var all []string
	for _, h := range hosts {
		all = append(all, h.addr)
	}
	slices.Sort(all)
	for _, h := range hosts {
		await.RequireTrue(t, func() bool {
			got, err := h.mon.GetReachableMembers()
			return err == nil && slices.Equal(all, got)
		}, 10*time.Second, 20*time.Millisecond)
		for i, s := range services {
			r, err := h.mon.GetResolver(s)
			require.NoError(t, err)
			waitMembers(t, r, []string{hosts[i].addr})
		}
		_, err := h.mon.GetResolver(primitives.WorkerService)
		require.ErrorIs(t, err, membership.ErrUnknownService)
	}
	for _, h := range hosts {
		h.mon.Stop()
	}
}

// TestStartStopIdempotent checks that Start and Stop act once, and that WaitUntilInitialized
// returns once Start has joined.
func TestStartStopIdempotent(t *testing.T) {
	logger := &fatalRecordingLogger{Logger: log.NewTestLogger()}
	h := newTestHost(t, primitives.HistoryService, fmt.Sprintf("tenure-test-%08x", rand.Uint32()), placementRendezvous, nil, testHostOptions{logger: logger})
	h.mon.Stop() // before Start: nothing to stop
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.mon.Start()
		h.mon.Start()
	}()
	waitForChannel(t, done, "Start did not return")
	require.Zero(t, logger.fatals.Load(), "a second Start does not join again")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, h.mon.WaitUntilInitialized(ctx))
	for s, r := range h.mon.resolvers {
		require.Equal(t, [2]bool{true, false}, resolverState(r), "%s resolver runs after Start", s)
	}
	r0, err := h.mon.GetResolver(primitives.HistoryService)
	require.NoError(t, err)
	require.NoError(t, r0.AddListener("l", make(chan *membership.ChangedEvent, 1)))
	h.mon.Stop()
	h.mon.Stop()
	for s, r := range h.mon.resolvers {
		require.Equal(t, [2]bool{true, true}, resolverState(r), "%s resolver stopped by Stop", s)
	}
	require.NoError(t, r0.AddListener("l", make(chan *membership.ChangedEvent, 1)), "Stop drops the listeners")
	h.mon.Start()
	require.Zero(t, logger.fatals.Load(), "no Start after Stop")
	r, err := h.mon.GetResolver(primitives.HistoryService)
	require.NoError(t, err)
	require.Empty(t, r.Members(), "a stopped monitor's resolvers are empty")
}

// resolverState returns whether r was started and whether it was stopped.
func resolverState(r *resolver) [2]bool {
	r.refreshMu.Lock()
	defer r.refreshMu.Unlock()
	return [2]bool{r.started, r.stopped}
}
