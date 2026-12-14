package tenure

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	tenureapi "github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/future"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/primitives"
)

const (
	// defaultMaxJoinDuration is membership.maxJoinDuration when it is 0, as for Ringpop.
	defaultMaxJoinDuration = 10 * time.Second
	// joinAttempts bounds Join to this many times maxJoinDuration, as Ringpop bounds its
	// bootstrap to five attempts.
	joinAttempts = 5
	// callTimeout bounds Leave, LeaveAt and SetDraining.
	callTimeout = 10 * time.Second
)

// monitor is a membership.Monitor on tenure membership. It keeps Ringpop's monitor's state
// rules: Start joins once, an eviction before or during Start keeps the host out, and Stop
// evicts a host that joined.
type monitor struct {
	stateLock sync.Mutex
	status    int32
	// evicted is set once EvictSelf or EvictSelfAt is called, and by Stop. After that, Start
	// does not join.
	evicted bool
	// joined is set once Start has joined and started the resolvers.
	joined bool

	lifecycleCtx    context.Context
	lifecycleCancel context.CancelFunc

	service         primitives.ServiceName
	self            core.Member
	membership      tenureapi.Membership
	maxJoinDuration time.Duration
	joinTime        time.Time
	resolvers       map[primitives.ServiceName]*resolver
	logger          log.Logger
	initialized     *future.FutureImpl[struct{}]
	watchDone       chan struct{}

	viewMu sync.Mutex
	view   core.View
}

var _ membership.Monitor = (*monitor)(nil)

// newMonitor returns the monitor of a host of service that joins m as self, with a resolver
// for every service of services. joinTime is the host's aligned join time, applied at Start.
// m must implement tenure.PropagationEstimator and tenure.LeaveScheduler.
func newMonitor(
	service primitives.ServiceName,
	services config.ServicePortMap,
	self core.Member,
	m tenureapi.Membership,
	placement string,
	replicaPoints int,
	maxJoinDuration time.Duration,
	joinTime time.Time,
	logger log.Logger,
) *monitor {
	if maxJoinDuration <= 0 {
		maxJoinDuration = defaultMaxJoinDuration
	}
	ctx, cancel := context.WithCancel(context.Background())
	mon := &monitor{
		status:          common.DaemonStatusInitialized,
		lifecycleCtx:    ctx,
		lifecycleCancel: cancel,
		service:         service,
		self:            self,
		membership:      m,
		maxJoinDuration: maxJoinDuration,
		joinTime:        joinTime,
		resolvers:       make(map[primitives.ServiceName]*resolver, len(services)),
		logger:          logger,
		initialized:     future.NewFuture[struct{}](),
		watchDone:       make(chan struct{}),
	}
	for s := range services {
		mon.resolvers[s] = newResolver(s, placement, replicaPoints, logger)
	}
	return mon
}

// Start joins tenure membership, unless the monitor was evicted or stopped, then feeds every
// view to the resolvers. Stop may run concurrently: the state lock is released while joining.
func (m *monitor) Start() {
	m.stateLock.Lock()
	if m.status != common.DaemonStatusInitialized {
		m.stateLock.Unlock()
		return
	}
	if m.evicted {
		m.stateLock.Unlock()
		m.logger.Info("membership monitor evicted before start, not joining membership")
		return
	}
	m.status = common.DaemonStatusStarted
	m.stateLock.Unlock()

	self := m.self
	self.JoinAt = joinAt(m.joinTime, time.Now())
	ctx, cancel := context.WithTimeout(m.lifecycleCtx, joinAttempts*m.maxJoinDuration)
	err := m.membership.Join(ctx, self)
	cancel()

	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if err != nil {
		if m.lifecycleCtx.Err() != nil || m.evicted {
			// Stop or an eviction ended the join. This is ok.
			return
		}
		m.logger.Fatal("unable to join tenure membership", tag.Error(err))
		return
	}
	if m.status != common.DaemonStatusStarted {
		// Stop was called while joining; it left already, but the join may have finished
		// after that.
		if err := m.leave(); err != nil {
			m.logger.Warn("unable to leave tenure membership after stop", tag.Error(err))
		}
		return
	}
	if m.evicted {
		m.logger.Info("membership monitor evicted during start, not joining membership")
		if err := m.leave(); err != nil {
			m.logger.Warn("unable to leave tenure membership after eviction", tag.Error(err))
		}
		return
	}

	views, err := m.membership.Watch(m.lifecycleCtx)
	if err != nil {
		m.logger.Fatal("unable to watch tenure membership", tag.Error(err))
		return
	}
	// The channel holds the current view: give it to every resolver before they start, so
	// that lookups work once Start returns.
	if v, ok := <-views; ok {
		m.apply(v)
	}
	for _, r := range m.resolvers {
		r.start()
	}
	go m.watch(views)
	m.joined = true
	m.initialized.Set(struct{}{}, nil)
}

// watch gives every later view to the resolvers until the channel closes.
func (m *monitor) watch(views <-chan core.View) {
	defer close(m.watchDone)
	for v := range views {
		m.apply(v)
	}
}

func (m *monitor) apply(v core.View) {
	m.viewMu.Lock()
	m.view = v
	m.viewMu.Unlock()
	for _, r := range m.resolvers {
		r.update(v)
	}
}

// leave leaves membership; a membership that has left already is no error.
func (m *monitor) leave() error {
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	if err := m.membership.Leave(ctx); err != nil && !errors.Is(err, tenureapi.ErrClosed) {
		return err
	}
	return nil
}

func (m *monitor) WaitUntilInitialized(ctx context.Context) error {
	_, err := m.initialized.Get(ctx)
	return err
}

// Stop stops the resolvers and leaves membership: a host that joined is evicted, and a join in
// progress ends. It is idempotent.
func (m *monitor) Stop() {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	if m.status != common.DaemonStatusStarted {
		return
	}
	m.status = common.DaemonStatusStopped
	m.lifecycleCancel()
	for _, r := range m.resolvers {
		r.stop()
	}
	if m.joined {
		m.evicted = true
	}
	if err := m.leave(); err != nil {
		m.logger.Warn("unable to evict self from membership on stop", tag.Error(err))
	}
	if m.joined {
		<-m.watchDone
	}
}

// markEvicted records that the host is leaving, so that a Start that has not joined yet does
// not join. It returns whether the host joined, and whether a join is in progress.
func (m *monitor) markEvicted() (joined, joining bool) {
	m.stateLock.Lock()
	defer m.stateLock.Unlock()
	m.evicted = true
	return m.joined, m.status == common.DaemonStatusStarted && !m.joined
}

func (m *monitor) EvictSelf() error {
	joined, joining := m.markEvicted()
	if !joined {
		m.logger.Info("evicting self before joining membership, membership will not be joined")
		if joining {
			// End the join in progress, so that the host never appears.
			return m.leave()
		}
		return nil
	}
	return m.leave()
}

func (m *monitor) EvictSelfAt(asOf time.Time) (time.Duration, error) {
	joined, joining := m.markEvicted()
	if !joined {
		m.logger.Info("evicting self before joining membership, membership will not be joined")
		if joining {
			return 0, m.leave()
		}
		return 0, nil
	}
	until := time.Until(asOf)
	if until <= 0 || until >= maxScheduledEventTime {
		return 0, m.leave()
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	if err := m.membership.(tenureapi.LeaveScheduler).LeaveAt(ctx, time.Unix(asOf.Unix(), 0)); err != nil {
		m.logger.Error("unable to schedule leaving tenure membership", tag.Error(err))
		return 0, err
	}
	// Leave a little after the scheduled time, once every host has stopped placing on this
	// one. The jitter spreads out hosts leaving at one aligned time.
	p := m.ApproximateMaxPropagationTime()
	leaveAfter := until + backoff.Jitter(p, 0.2)
	time.AfterFunc(leaveAfter, func() { _ = m.leave() })
	return leaveAfter + p, nil
}

func (m *monitor) GetResolver(service primitives.ServiceName) (membership.ServiceResolver, error) {
	r, ok := m.resolvers[service]
	if !ok {
		return nil, membership.ErrUnknownService
	}
	return r, nil
}

// GetReachableMembers returns the addresses of every member of the latest view, sorted.
func (m *monitor) GetReachableMembers() ([]string, error) {
	m.viewMu.Lock()
	defer m.viewMu.Unlock()
	addrs := make([]string, 0, len(m.view.Members))
	for _, mem := range m.view.Members {
		addrs = append(addrs, mem.Addr)
	}
	slices.Sort(addrs)
	return addrs, nil
}

func (m *monitor) SetDraining(draining bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	return m.membership.SetDraining(ctx, draining)
}

// ApproximateMaxPropagationTime returns the membership's estimate of how long a change takes
// to reach every host.
func (m *monitor) ApproximateMaxPropagationTime() time.Duration {
	return m.membership.(tenureapi.PropagationEstimator).Propagation()
}
