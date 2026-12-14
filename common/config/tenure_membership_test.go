package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// tenureConfigExample is the configuration example of the tenure membership provider: global
// membership on tenure gossip with Ringpop-compatible placement, and the per-service gossip port.
const tenureConfigExample = `
global:
  membership:
    maxJoinDuration: 30s
    broadcastAddress: 10.0.0.5
    provider: tenure
    tenure:
      kind: gossip
      placement: ringcompat
      gossip:
        seeds: ["10.0.0.5:6939", "10.0.0.6:6939"]
        profile: lan
        cluster: temporal-prod
        secretKeys: ["MDEyMzQ1Njc4OWFiY2RlZg=="]
      kubernetes:
        namespace: temporal
        group: t1
        memberID: pod-a
        kubeconfig: /etc/kube/config
services:
  history:
    rpc:
      grpcPort: 7234
      membershipPort: 6934
      tenureMembershipPort: 6939
      bindOnIP: 0.0.0.0
`

func TestTenureConfigYAML(t *testing.T) {
	var cfg Config
	require.NoError(t, yaml.Unmarshal([]byte(tenureConfigExample), &cfg))

	require.Equal(t, Membership{
		MaxJoinDuration:  30 * time.Second,
		BroadcastAddress: "10.0.0.5",
		Provider:         "tenure",
		Tenure: TenureMembership{
			Kind:      "gossip",
			Placement: "ringcompat",
			Gossip: TenureGossip{
				Seeds:      []string{"10.0.0.5:6939", "10.0.0.6:6939"},
				Profile:    "lan",
				Cluster:    "temporal-prod",
				SecretKeys: []string{"MDEyMzQ1Njc4OWFiY2RlZg=="},
			},
			Kubernetes: TenureKubernetes{
				Namespace:  "temporal",
				Group:      "t1",
				MemberID:   "pod-a",
				Kubeconfig: "/etc/kube/config",
			},
		},
	}, cfg.Global.Membership)

	rpc := cfg.Services["history"].RPC
	require.Equal(t, 7234, rpc.GRPCPort)
	require.Equal(t, 6934, rpc.MembershipPort)
	require.Equal(t, 6939, rpc.TenureMembershipPort)
	require.Equal(t, "0.0.0.0", rpc.BindOnIP)
}

func TestTenureConfigYAMLDefaults(t *testing.T) {
	var cfg Config
	require.NoError(t, yaml.Unmarshal([]byte("global:\n  membership:\n    maxJoinDuration: 10s\n"), &cfg))
	require.Empty(t, cfg.Global.Membership.Provider)
	require.Equal(t, TenureMembership{}, cfg.Global.Membership.Tenure)
}
