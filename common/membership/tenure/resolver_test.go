package tenure

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/hmdsefi/tenure/core"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/ringpop-go/hashring"
	rpmembership "github.com/temporalio/ringpop-go/membership"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/await"
)

// testMember returns a member of service at addr whose ID is its address, as on gossip.
func testMember(service primitives.ServiceName, addr string) core.Member {
	port := addr[len(addr)-4:]
	return core.Member{
		ID:   string(service) + "@" + addr,
		Addr: addr,
		Meta: map[string]string{roleKey: string(service), portKey: port},
		Slot: -1,
	}
}

// testView returns a view of members sorted by ID.
func testView(version uint64, members ...core.Member) core.View {
	ms := slices.Clone(members)
	slices.SortFunc(ms, func(a, b core.Member) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	return core.View{Version: version, Members: ms}
}

func addrsOf(hosts []membership.HostInfo) []string {
	out := make([]string, len(hosts))
	for i, h := range hosts {
		out[i] = h.GetAddress()
	}
	return out
}

// fakeClock is a settable clock for a resolver's now.
type fakeClock struct{ ns atomic.Int64 }

func newFakeClock(t time.Time) *fakeClock {
	c := &fakeClock{}
	c.ns.Store(t.UnixNano())
	return c
}
func (c *fakeClock) Now() time.Time      { return time.Unix(0, c.ns.Load()) }
func (c *fakeClock) Add(d time.Duration) { c.ns.Add(int64(d)) }
func (c *fakeClock) Set(t time.Time)     { c.ns.Store(t.UnixNano()) }
func newTestResolver(t *testing.T, service primitives.ServiceName, placement string) *resolver {
	r := newResolver(service, placement, 100, log.NewNoopLogger())
	t.Cleanup(r.stop)
	return r
}

// ringpopVisible is Ringpop's resolver filter (getReachableMembers): a member with startAt
// after now's second, or with stopAt at or before now's second, is left out; a missing label
// (0 here) is ignored.
func ringpopVisible(startAt, stopAt int64, now time.Time) bool {
	nowSec := now.Unix()
	if startAt != 0 && startAt > nowSec {
		return false
	}
	if stopAt != 0 && stopAt <= nowSec {
		return false
	}
	return true
}

// TestVisibleWindow checks AT-TMP-05's visible window: for 100,000 random pairs of a member's
// whole-second JoinAt and LeaveAt and a time, the resolver's host set holds the member exactly
// when Ringpop's startAt and stopAt labels would.
func TestVisibleWindow(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 0))
	const base = int64(1_800_000_000)
	second := func() int64 {
		if rng.IntN(4) == 0 {
			return 0 // no label
		}
		return base + rng.Int64N(11) - 5
	}
	clock := newFakeClock(time.Unix(base, 0))
	r := newTestResolver(t, primitives.HistoryService, placementRendezvous)
	r.now = clock.Now
	in, out := 0, 0
	for i := range 100_000 {
		startAt, stopAt := second(), second()
		nsec := rng.Int64N(int64(time.Second))
		if rng.IntN(4) == 0 {
			nsec = 0 // exactly on a whole second, where JoinAt and LeaveAt fall
		}
		now := time.Unix(base+rng.Int64N(13)-6, nsec)
		m := testMember(primitives.HistoryService, "10.0.0.1:7234")
		if startAt != 0 {
			m.JoinAt = time.Unix(startAt, 0)
		}
		if stopAt != 0 {
			m.LeaveAt = time.Unix(stopAt, 0)
		}
		want := ringpopVisible(startAt, stopAt, now)
		require.Equal(t, want, visible(m, now), "pair %d: startAt %d stopAt %d now %v", i, startAt, stopAt, now)

		clock.Set(now)
		r.update(testView(uint64(i+1), m))
		require.Equal(t, want, r.MemberCount() == 1, "pair %d through the resolver", i)
		if want {
			in++
		} else {
			out++
		}
	}
	t.Logf("visible %d, hidden %d", in, out)

	// The bounds themselves: JoinAt is inclusive, LeaveAt exclusive.
	at := time.Unix(base, 0)
	require.True(t, visible(core.Member{JoinAt: at}, at))
	require.False(t, visible(core.Member{JoinAt: at}, at.Add(-time.Nanosecond)))
	require.False(t, visible(core.Member{LeaveAt: at}, at))
	require.True(t, visible(core.Member{LeaveAt: at}, at.Add(-time.Nanosecond)))
	require.Positive(t, in)
	require.Positive(t, out)
}

// ringpopMember is a ringpop member keyed by address, as Temporal's hostInfo is.
type ringpopMember string

func (m ringpopMember) GetAddress() string          { return string(m) }
func (m ringpopMember) Identity() string            { return string(m) }
func (m ringpopMember) Label(string) (string, bool) { return "", false }

var _ rpmembership.Member = ringpopMember("")

// countPlacements wraps newPlacement for the test and returns the count of constructions.
func countPlacements(t *testing.T) *atomic.Int64 {
	var n atomic.Int64
	orig := newPlacement
	t.Cleanup(func() { newPlacement = orig })
	newPlacement = func(placement string, replicaPoints int, hosts []core.Member) core.Placement {
		n.Add(1)
		return orig(placement, replicaPoints, hosts)
	}
	return &n
}

// TestResolverPlacement checks AT-TMP-08 at the resolver: ringcompat places as Ringpop's
// hashring.New(farm.Fingerprint32, 100), rendezvous as core.Rank, LookupN is a prefix chain,
// and each refresh builds one placement and lookups build none.
func TestResolverPlacement(t *testing.T) {
	service := primitives.HistoryService
	var hosts []core.Member
	var addrs []string
	for i := range 7 {
		addr := fmt.Sprintf("10.0.%d.%d:7234", i, 10+i*7)
		hosts = append(hosts, testMember(service, addr))
		addrs = append(addrs, addr)
	}
	// A member of another service, and a second member at an address already placed.
	other := testMember(primitives.MatchingService, "10.0.9.9:7235")
	dup := hosts[2]
	dup.ID = "zz-" + dup.ID

	for _, placement := range []string{placementRendezvous, placementRingcompat} {
		t.Run(placement, func(t *testing.T) {
			built := countPlacements(t)
			r := newTestResolver(t, service, placement)
			built.Store(0)
			r.update(testView(1, append(slices.Clone(hosts), other, dup)...))
			require.Equal(t, int64(1), built.Load(), "one placement per refresh")
			require.Equal(t, 7, r.MemberCount())

			ring := hashring.New(farm.Fingerprint32, 100)
			for _, a := range addrs {
				ring.AddMembers(ringpopMember(a))
			}
			for i := range 10_000 {
				key := strconv.Itoa(i)
				h, err := r.Lookup(key)
				require.NoError(t, err)
				require.Equal(t, h.GetAddress(), h.Identity())
				n := 1 + i%9
				got := addrsOf(r.LookupN(key, n))
				require.Len(t, got, min(n, 7))
				require.Equal(t, h.GetAddress(), got[0], "Lookup is LookupN's first")
				require.Equal(t, got[:1], addrsOf(r.LookupN(key, 1)), "prefix chain")
				switch placement {
				case placementRingcompat:
					want, ok := ring.Lookup(key)
					require.True(t, ok)
					require.Equal(t, want, h.GetAddress(), "key %q", key)
					require.Equal(t, ring.LookupN(key, n), got, "key %q n %d", key, n)
				default:
					var want []string
					for _, m := range core.Rank(string(service), key, hosts, n) {
						want = append(want, m.Addr)
					}
					require.Equal(t, want, got, "key %q n %d", key, n)
				}
			}
			require.Equal(t, int64(1), built.Load(), "no placement built by lookups")
			require.Nil(t, r.LookupN("k", 0))
			require.Nil(t, r.LookupN("k", -1))

			r.refresh(false)
			require.Equal(t, int64(2), built.Load(), "one placement per refresh")
		})
	}

	t.Run("no hosts", func(t *testing.T) {
		r := newTestResolver(t, service, placementRingcompat)
		r.update(testView(1, other))
		h, err := r.Lookup("k")
		require.ErrorIs(t, err, membership.ErrInsufficientHosts)
		require.Nil(t, h)
		require.Len(t, r.refreshCh, 1, "Lookup requests a refresh")
		<-r.refreshCh
		require.Nil(t, r.LookupN("k", 3))
		require.Len(t, r.refreshCh, 1, "LookupN requests a refresh")
		require.Empty(t, r.Members())
		require.Empty(t, r.AvailableMembers())
	})
}

// TestResolverDraining checks that draining hosts stay placed and are left out only of the
// available members.
func TestResolverDraining(t *testing.T) {
	service := primitives.FrontendService
	// IDs in another order than the addresses: lists are sorted by address.
	a := testMember(service, "10.0.0.3:7233")
	a.ID = "a"
	b := testMember(service, "10.0.0.1:7233")
	b.ID = "c"
	c := testMember(service, "10.0.0.2:7233")
	c.ID = "b"
	b.Draining = true
	for _, placement := range []string{placementRendezvous, placementRingcompat} {
		t.Run(placement, func(t *testing.T) {
			r := newTestResolver(t, service, placement)
			r.update(testView(1, a, b, c))
			require.Equal(t, 3, r.MemberCount())
			require.Equal(t, 2, r.AvailableMemberCount())
			require.Equal(t, []string{"10.0.0.1:7233", "10.0.0.2:7233", "10.0.0.3:7233"}, addrsOf(r.Members()))
			require.Equal(t, []string{"10.0.0.2:7233", "10.0.0.3:7233"}, addrsOf(r.AvailableMembers()))
			owners := map[string]int{}
			for i := range 300 {
				h, err := r.Lookup(strconv.Itoa(i))
				require.NoError(t, err)
				owners[h.GetAddress()]++
			}
			require.Positive(t, owners[b.Addr], "the draining host keeps its keys")
			require.Len(t, owners, 3)
		})
	}
}

// recordingErrors records the messages and listener names of error lines.
type recordingErrors struct {
	log.Logger
	mu    sync.Mutex
	lines []string
}

func (r *recordingErrors) Error(msg string, tags ...tag.Tag) {
	r.mu.Lock()
	defer r.mu.Unlock()
	line := msg
	for _, tg := range tags {
		if tg.Key() == "listener-name" {
			line += " " + fmt.Sprint(tg.Value())
		}
	}
	r.lines = append(r.lines, line)
}

func eventString(e *membership.ChangedEvent) []string {
	var out []string
	for _, h := range e.HostsAdded {
		out = append(out, "+"+h.GetAddress())
	}
	for _, h := range e.HostsRemoved {
		out = append(out, "-"+h.GetAddress())
	}
	for _, h := range e.HostsChanged {
		out = append(out, "~"+h.GetAddress())
	}
	return out
}

func requireNoEvent(t *testing.T, ch <-chan *membership.ChangedEvent) {
	t.Helper()
	select {
	case e := <-ch:
		require.Failf(t, "unexpected event", "%v", eventString(e))
	default:
	}
}

func requireEvent(t *testing.T, ch <-chan *membership.ChangedEvent, want ...string) {
	t.Helper()
	select {
	case e := <-ch:
		require.Equal(t, want, eventString(e))
	default:
		require.Fail(t, "no event", "want %v", want)
	}
	requireNoEvent(t, ch)
}

// TestResolverListeners checks AT-TMP-10 at the resolver: one event per listener for each
// refresh that adds, removes or changes hosts, sent without blocking.
func TestResolverListeners(t *testing.T) {
	service := primitives.MatchingService
	logger := &recordingErrors{Logger: log.NewNoopLogger()}
	r := newResolver(service, placementRendezvous, 100, logger)
	defer r.stop()

	l1 := make(chan *membership.ChangedEvent, 5)
	l2 := make(chan *membership.ChangedEvent, 5)
	full := make(chan *membership.ChangedEvent)
	require.NoError(t, r.AddListener("l1", l1))
	require.NoError(t, r.AddListener("l2", l2))
	require.ErrorIs(t, r.AddListener("l1", make(chan *membership.ChangedEvent)), membership.ErrListenerAlreadyExist)
	require.NoError(t, r.AddListener("full", full))

	a := testMember(service, "10.0.0.2:7235")
	b := testMember(service, "10.0.0.1:7235")
	r.update(testView(1, a, b))
	requireEvent(t, l1, "+10.0.0.1:7235", "+10.0.0.2:7235")
	requireEvent(t, l2, "+10.0.0.1:7235", "+10.0.0.2:7235")
	require.Equal(t, []string{"Failed to send listener notification, channel full full"}, logger.lines)

	// The same members in a newer view: no event.
	r.update(testView(2, a, b))
	requireNoEvent(t, l1)

	bDraining := b
	bDraining.Draining = true
	r.update(testView(3, a, bDraining))
	requireEvent(t, l1, "~10.0.0.1:7235")
	requireEvent(t, l2, "~10.0.0.1:7235")

	aMeta := a
	aMeta.Meta = map[string]string{roleKey: string(service), portKey: "7235", "zone": "z1"}
	r.update(testView(4, aMeta, bDraining))
	requireEvent(t, l1, "~10.0.0.2:7235")
	requireEvent(t, l2, "~10.0.0.2:7235")

	aLeave := aMeta
	aLeave.LeaveAt = time.Now().Add(time.Hour)
	r.update(testView(5, aLeave, bDraining))
	requireEvent(t, l1, "~10.0.0.2:7235")
	<-l2

	c := testMember(service, "10.0.0.3:7235")
	require.NoError(t, r.RemoveListener("l2"))
	require.NoError(t, r.RemoveListener("unknown"))
	r.update(testView(6, bDraining, c))
	requireEvent(t, l1, "+10.0.0.3:7235", "-10.0.0.2:7235")
	requireNoEvent(t, l2)
	r.update(testView(7, c))
	requireEvent(t, l1, "-10.0.0.1:7235")
	require.NoError(t, r.AddListener("l2", l2), "a removed name can be added again")

	r.stop()
	r.update(testView(8, c))
	requireNoEvent(t, l1)
	require.Empty(t, r.Members(), "stop drops the host set")
	require.NoError(t, r.AddListener("l1", l1), "stop drops the listeners")
}

// TestResolverRefreshSchedule checks AT-TMP-11 at the resolver: a refresh on every view, at each
// future JoinAt and LeaveAt (one timer per distinct time), on request and periodically but not
// within 4 s of the last refresh, with lookups from 32 goroutines meanwhile.
func TestResolverRefreshSchedule(t *testing.T) {
	service := primitives.HistoryService
	var calls atomic.Int64
	orig := refreshed
	t.Cleanup(func() { refreshed = orig })
	refreshed = func(s string, addrs []string) {
		calls.Add(1)
		orig(s, addrs)
	}

	t.Run("lazy refreshes", func(t *testing.T) {
		clock := newFakeClock(time.Now())
		r := newResolver(service, placementRendezvous, 100, log.NewNoopLogger())
		r.now = clock.Now
		r.refreshInterval = 20 * time.Millisecond
		defer r.stop()
		calls.Store(0)

		r.update(testView(1, testMember(service, "10.0.0.1:7234")))
		r.update(testView(2, testMember(service, "10.0.0.1:7234")))
		require.Equal(t, int64(2), calls.Load(), "every view refreshes")

		r.start()
		clock.Add(3999 * time.Millisecond)
		r.RequestRefresh()
		time.Sleep(100 * time.Millisecond) //nolint:forbidigo // waiting for refreshes that must not happen
		require.Equal(t, int64(2), calls.Load(), "requested and periodic refreshes within 4 s are skipped")

		clock.Add(time.Millisecond)
		await.RequireTrue(t, func() bool { return calls.Load() == 3 }, 5*time.Second, time.Millisecond)
		time.Sleep(100 * time.Millisecond) //nolint:forbidigo // waiting for refreshes that must not happen
		require.Equal(t, int64(3), calls.Load(), "one periodic refresh, then 4 s quiet again")

		clock.Add(4 * time.Second)
		r.RequestRefresh()
		await.RequireTrue(t, func() bool { return calls.Load() == 4 }, 5*time.Second, time.Millisecond)

		r.update(testView(3, testMember(service, "10.0.0.1:7234")))
		require.Equal(t, int64(5), calls.Load(), "a view refreshes within 4 s")
	})

	t.Run("scheduled times", func(t *testing.T) {
		r := newTestResolver(t, service, placementRingcompat)
		calls.Store(0)
		now := time.Now()
		at := time.Unix(now.Unix()+2, 0)
		joining1 := testMember(service, "10.0.0.1:7234")
		joining1.JoinAt = at
		joining2 := testMember(service, "10.0.0.2:7234")
		joining2.JoinAt = at
		leaving := testMember(service, "10.0.0.3:7234")
		leaving.LeaveAt = at
		later := testMember(service, "10.0.0.4:7234")
		later.JoinAt = at.Add(time.Hour)
		otherService := testMember(primitives.MatchingService, "10.0.0.5:7235")
		otherService.JoinAt = at.Add(time.Second)

		r.update(testView(1, joining1, joining2, leaving, later, otherService))
		require.Equal(t, []string{"10.0.0.3:7234"}, addrsOf(r.Members()))
		require.Len(t, timersOf(r), 2, "one timer per distinct time of the service's members")

		await.RequireTrue(t, func() bool { return r.MemberCount() == 2 }, 5*time.Second, 10*time.Millisecond)
		require.False(t, time.Now().Before(at), "the hosts change at the scheduled time, not before")
		require.Equal(t, []string{"10.0.0.1:7234", "10.0.0.2:7234"}, addrsOf(r.Members()))
		require.Equal(t, int64(2), calls.Load(), "one refresh for the view, one for the time")
		require.Len(t, timersOf(r), 1, "the fired timer is gone")

		r.stop()
		require.Empty(t, timersOf(r), "stop stops the timers")
	})

	t.Run("a LeaveAt alone arms a timer", func(t *testing.T) {
		r := newTestResolver(t, service, placementRendezvous)
		leaving := testMember(service, "10.0.0.1:7234")
		leaving.LeaveAt = time.Now().Add(time.Hour)
		r.update(testView(1, leaving))
		require.Len(t, timersOf(r), 1)
	})

	t.Run("a timer firing early waits", func(t *testing.T) {
		clock := newFakeClock(time.Now())
		r := newTestResolver(t, service, placementRendezvous)
		r.now = clock.Now
		joining := testMember(service, "10.0.0.1:7234")
		joining.JoinAt = clock.Now().Add(30 * time.Millisecond)
		calls.Store(0)
		r.update(testView(1, joining))
		require.Zero(t, r.MemberCount())
		// The timers fire by the real clock while this clock stands still: no refresh yet.
		time.Sleep(200 * time.Millisecond) //nolint:forbidigo // waiting for refreshes that must not happen
		require.Equal(t, int64(1), calls.Load())
		require.Zero(t, r.MemberCount())
		clock.Add(30 * time.Millisecond)
		await.RequireTrue(t, func() bool { return r.MemberCount() == 1 }, 5*time.Second, time.Millisecond)
		require.Equal(t, int64(2), calls.Load())
	})

	t.Run("32 goroutines", func(t *testing.T) {
		r := newTestResolver(t, service, placementRingcompat)
		r.refreshInterval = time.Millisecond
		r.start()
		setA := []core.Member{testMember(service, "10.0.1.1:7234"), testMember(service, "10.0.1.2:7234")}
		setB := []core.Member{testMember(service, "10.0.2.1:7234"), testMember(service, "10.0.2.2:7234"), testMember(service, "10.0.2.3:7234")}
		inA := func(a string) bool { return a[:7] == "10.0.1." }
		r.update(testView(1, setA...))

		var wg sync.WaitGroup
		stop := make(chan struct{})
		var version atomic.Uint64
		version.Store(1)
		for g := range 32 {
			wg.Go(func() {
				events := make(chan *membership.ChangedEvent, 1)
				name := fmt.Sprintf("g%d", g)
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					switch g % 4 {
					case 0:
						if i%2 == 0 {
							r.update(testView(version.Add(1), setA...))
						} else {
							r.update(testView(version.Add(1), setB...))
						}
					case 1:
						got := addrsOf(r.LookupN(strconv.Itoa(i), 3))
						require.NotEmpty(t, got)
						for _, a := range got {
							require.Equal(t, inA(got[0]), inA(a), "one lookup reads one snapshot: %v", got)
						}
						require.Len(t, got, map[bool]int{true: 2, false: 3}[inA(got[0])])
					case 2:
						ms := addrsOf(r.Members())
						require.True(t, slices.Equal(ms, []string{"10.0.1.1:7234", "10.0.1.2:7234"}) ||
							slices.Equal(ms, []string{"10.0.2.1:7234", "10.0.2.2:7234", "10.0.2.3:7234"}), "%v", ms)
						_ = r.AvailableMembers()
						_ = r.MemberCount() + r.AvailableMemberCount()
					default:
						r.RequestRefresh()
						_ = r.AddListener(name, events)
						select {
						case <-events:
						default:
						}
						_ = r.RemoveListener(name)
					}
				}
			})
		}
		time.Sleep(500 * time.Millisecond) //nolint:forbidigo // letting the goroutines run
		close(stop)
		wg.Wait()
	})
}

// TestRefreshedHook checks AT-TMP-18's hook part: refreshed is called exactly once per refresh,
// with the service and the sorted host-set addresses.
func TestRefreshedHook(t *testing.T) {
	service := primitives.FrontendService
	type call struct {
		service string
		addrs   []string
	}
	var mu sync.Mutex
	var calls []call
	orig := refreshed
	t.Cleanup(func() { refreshed = orig })
	refreshed = func(s string, addrs []string) {
		mu.Lock()
		calls = append(calls, call{s, addrs})
		mu.Unlock()
		orig(s, addrs)
	}

	clock := newFakeClock(time.Now())
	r := newTestResolver(t, service, placementRendezvous)
	r.now = clock.Now
	require.Empty(t, calls, "no refresh, no call")

	draining := testMember(service, "10.0.0.2:7233")
	draining.ID = "z"
	draining.Draining = true
	r.update(testView(1, testMember(service, "10.0.0.3:7233"), draining, testMember(primitives.HistoryService, "10.0.0.1:7234")))
	r.update(testView(2))
	r.refresh(true) // skipped: within 4 s
	clock.Add(5 * time.Second)
	r.refresh(true)
	r.refresh(false)

	t.Logf("refreshed calls: %d", len(calls))
	require.Equal(t, []call{
		{"frontend", []string{"10.0.0.2:7233", "10.0.0.3:7233"}},
		{"frontend", []string{}},
		{"frontend", []string{}},
		{"frontend", []string{}},
	}, calls)
}

// timersOf returns a copy of r's armed timers, read under its lock.
func timersOf(r *resolver) map[int64]*time.Timer {
	r.refreshMu.Lock()
	defer r.refreshMu.Unlock()
	return maps.Clone(r.timers)
}
