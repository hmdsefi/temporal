package selfhost

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/temporal/environment"
)

func TestListenIP(t *testing.T) {
	ip, err := ListenIP(&config.RPC{BindOnIP: "10.0.0.5"})
	require.NoError(t, err)
	require.Equal(t, net.ParseIP("10.0.0.5"), ip)

	ip, err = ListenIP(&config.RPC{BindOnLocalHost: true})
	require.NoError(t, err)
	require.Equal(t, net.ParseIP(environment.GetLocalhostIP()), ip)

	_, err = ListenIP(&config.RPC{BindOnLocalHost: true, BindOnIP: "10.0.0.5"})
	require.ErrorIs(t, err, ErrBindOnLocalHostAndIP)

	_, err = ListenIP(&config.RPC{BindOnIP: "10.0.0"})
	require.ErrorIs(t, err, ErrBindOnIPInvalid)

	want, wantErr := config.ListenIP()
	ip, err = ListenIP(&config.RPC{})
	require.Equal(t, wantErr, err)
	require.Equal(t, want, ip)
}

func TestJoinTime(t *testing.T) {
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		dynamicconfig.HistoryAlignMembershipChange.Key():  10 * time.Second,
		dynamicconfig.MatchingAlignMembershipChange.Key(): 5 * time.Second,
	}, log.NewNoopLogger())
	now := time.Date(2026, 12, 11, 10, 0, 3, 0, time.UTC)

	require.Equal(t, time.Date(2026, 12, 11, 10, 0, 10, 0, time.UTC), JoinTime(primitives.HistoryService, dc, time.Second, now).UTC())
	require.Equal(t, time.Date(2026, 12, 11, 10, 0, 5, 0, time.UTC), JoinTime(primitives.MatchingService, dc, time.Second, now).UTC())
	require.True(t, JoinTime(primitives.FrontendService, dc, time.Second, now).IsZero())
	require.True(t, JoinTime(primitives.HistoryService, dynamicconfig.NewNoopCollection(), time.Second, now).IsZero())
}
