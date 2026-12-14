package temporal

import (
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/membership/static"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/rpc/encryption"
	"go.uber.org/fx"
	"go.uber.org/mock/gomock"
)

// freeTCPUDPPort returns a port of 127.0.0.1 free for TCP and UDP.
func freeTCPUDPPort(t *testing.T) int {
	t.Helper()
	for range 100 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		port := l.Addr().(*net.TCPAddr).Port
		_ = l.Close()
		u, err := net.ListenPacket("udp", "127.0.0.1:"+strconv.Itoa(port))
		if err != nil {
			continue
		}
		_ = u.Close()
		return port
	}
	require.FailNow(t, "no free port")
	return 0
}

// TestMembershipProviderSelection checks AT-TMP-01 (without its tenure-bridge row): static hosts
// win, "" and "ringpop" select Ringpop, "tenure" selects tenure, and any other provider fails the
// service's construction. Each row is checked by the monitor's concrete type.
func TestMembershipProviderSelection(t *testing.T) {
	service := primitives.HistoryService
	cases := []struct {
		name     string
		provider string
		static   bool
		wantType string
		wantErr  string
	}{
		{name: "static hosts", provider: "tenure", static: true, wantType: "*static.staticMonitor"},
		{name: "empty", provider: "", wantType: "*ringpop.monitor"},
		{name: "ringpop", provider: "ringpop", wantType: "*ringpop.monitor"},
		{name: "tenure", provider: "tenure", wantType: "*tenure.monitor"},
		{name: "consul", provider: "consul", wantErr: `membership: unknown provider "consul"; want "ringpop", "tenure" or "tenure-bridge"`},
		{name: "tenure-bridge until it exists", provider: "tenure-bridge", wantErr: `membership: unknown provider "tenure-bridge"; want "ringpop", "tenure" or "tenure-bridge"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mgr := persistence.NewMockClusterMetadataManager(ctrl)
			mgr.EXPECT().GetCurrentClusterMetadata(gomock.Any()).Return(&persistence.GetClusterMetadataResponse{
				ClusterMetadata: &persistencespb.ClusterMetadata{},
			}, nil).AnyTimes()

			port := freeTCPUDPPort(t)
			membershipCfg := &config.Membership{
				MaxJoinDuration:  time.Second,
				BroadcastAddress: "127.0.0.1",
				Provider:         tc.provider,
				Tenure: config.TenureMembership{
					Kind: "gossip",
					Gossip: config.TenureGossip{
						Profile: "local",
						Cluster: fmt.Sprintf("provider-selection-%d", port),
					},
				},
			}
			rpc := &config.RPC{BindOnIP: "127.0.0.1", GRPCPort: port, MembershipPort: port}
			var staticHosts map[primitives.ServiceName]static.Hosts
			if tc.static {
				addr := "127.0.0.1:" + strconv.Itoa(port)
				staticHosts = map[primitives.ServiceName]static.Hosts{service: {All: []string{addr}, Self: addr}}
			}

			var mon membership.Monitor
			app := fx.New(
				fx.NopLogger,
				fx.Supply(membershipCfg, service, config.ServicePortMap{service: port}, rpc, &cluster.Config{}),
				fx.Provide(
					func() log.Logger { return log.NewNoopLogger() },
					func() *dynamicconfig.Collection { return dynamicconfig.NewNoopCollection() },
					func() persistence.ClusterMetadataManager { return mgr },
					func() encryption.TLSConfigProvider { return nil },
				),
				selectMembershipModule(tc.provider, staticHosts),
				fx.Populate(&mon),
			)
			if tc.wantErr != "" {
				require.ErrorContains(t, app.Err(), tc.wantErr)
				return
			}
			require.NoError(t, app.Err())
			require.Equal(t, tc.wantType, fmt.Sprintf("%T", mon))
			require.NoError(t, app.Start(t.Context()))
			require.NoError(t, app.Stop(t.Context()))
		})
	}
}
