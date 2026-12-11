package tenuretest

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
)

func TestParse(t *testing.T) {
	for value, want := range map[string]struct {
		placement string
		on        bool
	}{
		"":                         {"", false},
		"tenure-gossip":            {"rendezvous", true},
		"tenure-gossip-ringcompat": {"ringcompat", true},
	} {
		placement, on, err := parse(value)
		require.NoError(t, err)
		require.Equal(t, want.placement, placement, value)
		require.Equal(t, want.on, on, value)
	}
	for _, value := range []string{"zk", "tenure", "Tenure-Gossip", "ringpop"} {
		_, _, err := parse(value)
		require.EqualError(t, err, `TEMPORAL_TEST_MEMBERSHIP: unknown value "`+value+`"`)
	}
}

func TestConfigureGossip(t *testing.T) {
	cfg := &config.Config{Services: map[string]config.Service{
		"frontend": {RPC: config.RPC{GRPCPort: 7233, BindOnIP: "127.0.0.1"}},
		"history":  {RPC: config.RPC{GRPCPort: 7234, BindOnIP: "127.0.0.1"}},
	}}
	ConfigureGossip(cfg, "c1", "ringcompat")
	m := cfg.Global.Membership
	require.Equal(t, "tenure", m.Provider)
	require.Equal(t, "127.0.0.1", m.BroadcastAddress)
	require.Equal(t, "gossip", m.Tenure.Kind)
	require.Equal(t, "ringcompat", m.Tenure.Placement)
	require.Equal(t, "local", m.Tenure.Gossip.Profile)
	require.Equal(t, "c1", m.Tenure.Gossip.Cluster)
	fe, hi := cfg.Services["frontend"].RPC.TenureMembershipPort, cfg.Services["history"].RPC.TenureMembershipPort
	require.Positive(t, fe)
	require.Positive(t, hi)
	require.NotEqual(t, fe, hi)
	require.Equal(t, 7233, cfg.Services["frontend"].RPC.GRPCPort)
	require.ElementsMatch(t, []string{"127.0.0.1:" + strconv.Itoa(fe), "127.0.0.1:" + strconv.Itoa(hi)}, m.Tenure.Gossip.Seeds)
}
