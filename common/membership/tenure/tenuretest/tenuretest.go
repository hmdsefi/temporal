// Package tenuretest puts Temporal's test clusters on tenure gossip membership when the
// TEMPORAL_TEST_MEMBERSHIP environment variable asks for it: "tenure-gossip" for rendezvous
// placement, "tenure-gossip-ringcompat" for Ringpop-compatible placement. Unset, test clusters
// behave as upstream.
package tenuretest

import (
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"sync"

	"go.temporal.io/server/common/config"
	"go.temporal.io/testx/freeport"
)

// Env names the environment variable that selects the membership of test clusters.
const Env = "TEMPORAL_TEST_MEMBERSHIP"

const (
	// TenureGossip runs test clusters on tenure gossip with rendezvous placement.
	TenureGossip = "tenure-gossip"
	// TenureGossipRingcompat runs test clusters on tenure gossip with Ringpop-compatible
	// placement.
	TenureGossipRingcompat = "tenure-gossip-ringcompat"
)

// parse returns the placement a value of Env asks for and whether it asks for tenure, or an
// error for an unknown value.
func parse(value string) (placement string, on bool, err error) {
	switch value {
	case "":
		return "", false, nil
	case TenureGossip:
		return "rendezvous", true, nil
	case TenureGossipRingcompat:
		return "ringcompat", true, nil
	default:
		return "", false, fmt.Errorf("%s: unknown value %q", Env, value)
	}
}

type modeResult struct {
	placement string
	on        bool
	err       error
}

var mode = sync.OnceValue(func() modeResult {
	placement, on, err := parse(os.Getenv(Env))
	return modeResult{placement, on, err}
})

// Mode returns the placement test clusters run on and whether they run on tenure membership,
// reading Env once per process, or the error "TEMPORAL_TEST_MEMBERSHIP: unknown value
// "<value>"" for an unknown value. Test binaries check it once as they start, and exit with
// code 2 and the error when it is not nil.
func Mode() (placement string, on bool, err error) {
	m := mode()
	return m.placement, m.on, m.err
}

// Configure puts cfg on tenure gossip membership when Env asks for it, and reports whether it
// did. Every service of cfg gets a free tenureMembershipPort on 127.0.0.1 and every service's
// gossip address is a seed. cluster labels the gossip messages, so it must be unique to the
// test cluster.
func Configure(cfg *config.Config, cluster string) bool {
	placement, on, err := Mode()
	if !on || err != nil {
		return false
	}
	ConfigureGossip(cfg, cluster, placement)
	return true
}

// ConfigureGossip puts cfg on tenure gossip membership with placement, as Configure does.
func ConfigureGossip(cfg *config.Config, cluster, placement string) {
	names := make([]string, 0, len(cfg.Services))
	for name := range cfg.Services {
		names = append(names, name)
	}
	slices.Sort(names)
	var seeds []string
	for _, name := range names {
		svc := cfg.Services[name]
		port := FreePort()
		svc.RPC.TenureMembershipPort = port
		cfg.Services[name] = svc
		seeds = append(seeds, net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	}
	m := &cfg.Global.Membership
	m.Provider = "tenure"
	m.BroadcastAddress = "127.0.0.1"
	m.Tenure = config.TenureMembership{
		Kind:      "gossip",
		Placement: placement,
		Gossip: config.TenureGossip{
			Seeds:   seeds,
			Profile: "local",
			Cluster: cluster,
		},
	}
}

var (
	usedMu sync.Mutex
	used   = map[int]bool{}
)

// FreePort returns a port of 127.0.0.1 free for both TCP and UDP, as gossip listens on both,
// and never the same port twice in a process.
func FreePort() int {
	usedMu.Lock()
	defer usedMu.Unlock()
	for range 1000 {
		port := freeport.MustGetFreePort()
		if used[port] {
			continue
		}
		udp, err := net.ListenPacket("udp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			continue
		}
		_ = udp.Close()
		used[port] = true
		return port
	}
	panic("tenuretest: no free port for both TCP and UDP") //nolint:forbidigo // test support: a test cluster cannot run without a port
}
