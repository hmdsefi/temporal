package tenure

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/hmdsefi/tenure/core"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/membership/selfhost"
	"go.temporal.io/server/common/primitives"
)

const (
	// roleKey is the member label holding the host's service name. The resolver of a service
	// places keys on the members whose role is that service.
	roleKey = "role"
	// portKey is the member label holding the host's gRPC port.
	portKey = "port"

	kindGossip     = "gossip"
	kindKubernetes = "kubernetes"

	// maxScheduledEventTime bounds how far ahead a join or leave time may be, as Ringpop's
	// monitor bounds its startAt and stopAt labels (maxScheduledEventTimeSeconds).
	maxScheduledEventTime = 15 * time.Second

	// podNameEnv names the variable a Kubernetes member ID defaults to.
	podNameEnv = "POD_NAME"
)

// errBroadcastAddressRequired is Ringpop's error for a host that listens on all interfaces and
// sets no broadcast address.
var errBroadcastAddressRequired = errors.New("broadcastAddress required when listening on all interfaces (0.0.0.0/[::])")

// hostParams holds what a host's tenure identity is computed from.
type hostParams struct {
	Service      primitives.ServiceName
	ServicePorts config.ServicePortMap
	RPC          *config.RPC
	Membership   *config.Membership
}

// listenIP returns the IP the host listens on, as Ringpop's factory chooses it.
func listenIP(rpc *config.RPC) (net.IP, error) {
	ip, err := selfhost.ListenIP(rpc)
	if err != nil {
		return nil, fmt.Errorf("ListenIP failed: %w", err)
	}
	return ip, nil
}

// broadcastIP returns the IP other hosts reach this host at: membership.broadcastAddress when
// set, else the listen IP, which must then not be unspecified.
func broadcastIP(rpc *config.RPC, broadcastAddress string) (net.IP, error) {
	if broadcastAddress != "" {
		ip := net.ParseIP(broadcastAddress)
		if ip == nil {
			return nil, fmt.Errorf("tenure membership: malformed broadcastAddress %q", broadcastAddress)
		}
		return ip, nil
	}
	ip, err := listenIP(rpc)
	if err != nil {
		return nil, err
	}
	if ip.IsUnspecified() {
		return nil, errBroadcastAddressRequired
	}
	return ip, nil
}

// selfAddr returns the address other hosts reach this host's service at: the broadcast IP and
// the service's gRPC port. It returns membership.ErrUnknownService when the service has no port.
func selfAddr(p hostParams) (string, error) {
	port, ok := p.ServicePorts[p.Service]
	if !ok {
		return "", membership.ErrUnknownService
	}
	ip, err := broadcastIP(p.RPC, p.Membership.BroadcastAddress)
	if err != nil {
		return "", err
	}
	return net.JoinHostPort(ip.String(), strconv.Itoa(port)), nil
}

// kubernetesMemberID returns the configured Kubernetes member ID, or the POD_NAME environment
// variable when none is configured; "" when neither is set.
func kubernetesMemberID(cfg *config.TenureKubernetes, getenv func(string) string) string {
	if cfg.MemberID != "" {
		return cfg.MemberID
	}
	return getenv(podNameEnv)
}

// selfMember returns the host's tenure member for membership kind ("gossip" or
// "kubernetes"): ID "<service>@<addr>" on gossip and "<memberID>-<service>" on Kubernetes,
// Addr the service address, Meta the service's role and gRPC port, and Slot -1. JoinAt is left
// zero: the monitor sets it when it joins.
func selfMember(p hostParams, kind, memberID string) (core.Member, error) {
	addr, err := selfAddr(p)
	if err != nil {
		return core.Member{}, err
	}
	var id string
	switch kind {
	case kindGossip:
		id = string(p.Service) + "@" + addr
	case kindKubernetes:
		id = memberID + "-" + string(p.Service)
	default:
		return core.Member{}, fmt.Errorf("tenure membership: kind %q: want %q or %q", kind, kindGossip, kindKubernetes)
	}
	return core.Member{
		ID:   id,
		Addr: addr,
		Meta: map[string]string{
			roleKey: string(p.Service),
			portKey: strconv.Itoa(p.ServicePorts[p.Service]),
		},
		Slot: -1,
	}, nil
}

// newHostInfoProvider returns the provider of this host's HostInfo, whose identity and address
// are the service address.
func newHostInfoProvider(p hostParams) (membership.HostInfoProvider, error) {
	addr, err := selfAddr(p)
	if err != nil {
		return nil, err
	}
	return membership.NewHostInfoProvider(membership.NewHostInfoFromAddress(addr)), nil
}

// joinAt returns the JoinAt a host joins with for the aligned join time t: t at its whole
// second when it is after now and less than 15 s ahead, as Ringpop sets its startAt label,
// and the zero time otherwise.
func joinAt(t, now time.Time) time.Time {
	until := t.Sub(now)
	if until > 0 && until < maxScheduledEventTime {
		return time.Unix(t.Unix(), 0)
	}
	return time.Time{}
}

// scheduledJoinAt returns the JoinAt of a host of service that joins at now: the service's
// aligned join time (selfhost.JoinTime) after propagation, through joinAt.
func scheduledJoinAt(
	service primitives.ServiceName,
	dc *dynamicconfig.Collection,
	propagation time.Duration,
	now time.Time,
) time.Time {
	return joinAt(selfhost.JoinTime(service, dc, propagation, now), now)
}
