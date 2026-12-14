// Package selfhost holds the parts of a host's membership identity that every membership
// provider computes the same way: the IP the host listens on and the time it joins at.
package selfhost

import (
	"errors"
	"net"
	"time"

	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/util"
	"go.temporal.io/server/temporal/environment"
)

var (
	// ErrBindOnLocalHostAndIP is returned by ListenIP when both bindOnLocalHost and bindOnIP
	// are set.
	ErrBindOnLocalHostAndIP = errors.New("bindOnLocalHost and bindOnIP are mutually exclusive")
	// ErrBindOnIPInvalid is returned by ListenIP when bindOnIP is not an IP address.
	ErrBindOnIPInvalid = errors.New("unable to parse bindOnIP value")
)

// ListenIP returns the IP a service listens on: the local host's IP when rpc.BindOnLocalHost
// is set, rpc.BindOnIP when that is set, and otherwise the best IP of the host's interfaces
// (config.ListenIP). It returns ErrBindOnLocalHostAndIP or ErrBindOnIPInvalid for a bad
// configuration, and config.ListenIP's error unchanged.
func ListenIP(rpc *config.RPC) (net.IP, error) {
	if rpc.BindOnLocalHost && len(rpc.BindOnIP) > 0 {
		return nil, ErrBindOnLocalHostAndIP
	}
	if rpc.BindOnLocalHost {
		return net.ParseIP(environment.GetLocalhostIP()), nil
	}
	if len(rpc.BindOnIP) > 0 {
		if ip := net.ParseIP(rpc.BindOnIP); ip != nil {
			return ip, nil
		}
		return nil, ErrBindOnIPInvalid
	}
	return config.ListenIP()
}

// JoinTime returns the time a host of service should become visible in membership: the next
// multiple of the service's alignMembershipChange setting after now plus maxPropagation,
// or the zero time when the service has no alignment (only matching and history have one).
func JoinTime(
	service primitives.ServiceName,
	dc *dynamicconfig.Collection,
	maxPropagation time.Duration,
	now time.Time,
) time.Time {
	var alignTime time.Duration
	switch service {
	case primitives.MatchingService:
		alignTime = dynamicconfig.MatchingAlignMembershipChange.Get(dc)()
	case primitives.HistoryService:
		alignTime = dynamicconfig.HistoryAlignMembershipChange.Get(dc)()
	default:
	}
	if alignTime == 0 {
		return time.Time{}
	}
	return util.NextAlignedTime(now.Add(maxPropagation), alignTime)
}
