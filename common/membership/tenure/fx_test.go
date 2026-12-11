package tenure

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/primitives"
)

// key16 is a base64 AES key of 16 bytes.
const key16 = "MDEyMzQ1Njc4OWFiY2RlZg=="

func validCheckParams() checkParams {
	return checkParams{
		Provider: ProviderTenure,
		Config: &config.TenureMembership{
			Kind:      kindGossip,
			Placement: placementRendezvous,
			Gossip:    config.TenureGossip{Profile: profileLAN, SecretKeys: []string{key16}},
		},
		Service:       primitives.HistoryService,
		RPC:           &config.RPC{MembershipPort: 6934, TenureMembershipPort: 6939},
		ReplicaPoints: 100,
		Getenv:        func(string) string { return "" },
	}
}

// TestConfigChecks checks AT-TMP-02: one case per TMP-020 row, in the rows' order.
func TestConfigChecks(t *testing.T) {
	kube := func(p *checkParams, k config.TenureKubernetes) {
		p.Config.Kind = kindKubernetes
		p.Config.Kubernetes = k
	}
	cases := []struct {
		name    string
		edit    func(*checkParams)
		wantErr string
	}{
		{name: "valid gossip", edit: func(*checkParams) {}},
		{name: "valid gossip defaults", edit: func(p *checkParams) {
			p.Config.Placement, p.Config.Gossip = "", config.TenureGossip{}
			p.RPC.TenureMembershipPort = 0
		}},
		{name: "valid gossip ringcompat", edit: func(p *checkParams) { p.Config.Placement = placementRingcompat }},
		{name: "valid kubernetes", edit: func(p *checkParams) { kube(p, config.TenureKubernetes{Group: "t1", MemberID: "pod-a"}) }},
		{name: "valid kubernetes from POD_NAME", edit: func(p *checkParams) {
			kube(p, config.TenureKubernetes{})
			p.Getenv = func(k string) string { return map[string]string{"POD_NAME": "pod-b", "POD_NAMESPACE": "temporal"}[k] }
		}},
		{name: "valid bridge", edit: func(p *checkParams) {
			p.Provider, p.Config.Placement = providerTenureBridge, placementRingcompat
		}},

		{name: "1 kind", edit: func(p *checkParams) { p.Config.Kind = "etcd" },
			wantErr: `tenure membership: kind "etcd": want "gossip" or "kubernetes"`},
		{name: "1 kind empty", edit: func(p *checkParams) { p.Config.Kind = "" },
			wantErr: `tenure membership: kind "": want "gossip" or "kubernetes"`},
		{name: "2 placement", edit: func(p *checkParams) { p.Config.Placement = "hashring" },
			wantErr: `tenure membership: placement "hashring": want "rendezvous" or "ringcompat"`},
		{name: "3 bridge with rendezvous", edit: func(p *checkParams) { p.Provider = providerTenureBridge },
			wantErr: `tenure membership: provider "tenure-bridge" needs placement "ringcompat"`},
		{name: "3 bridge with default placement", edit: func(p *checkParams) { p.Provider, p.Config.Placement = providerTenureBridge, "" },
			wantErr: `tenure membership: provider "tenure-bridge" needs placement "ringcompat"`},
		{name: "4 gossip profile", edit: func(p *checkParams) { p.Config.Gossip.Profile = "LAN" },
			wantErr: `tenure membership: gossip: profile "LAN": want "lan", "local" or "wan"`},
		{name: "5 secret key base64", edit: func(p *checkParams) { p.Config.Gossip.SecretKeys = []string{key16, "not base64!"} },
			wantErr: `tenure membership: gossip: secretKeys[1]: illegal base64 data at input byte 3`},
		{name: "5 secret key length", edit: func(p *checkParams) { p.Config.Gossip.SecretKeys = []string{"MDEyMzQ1Njc="} },
			wantErr: `tenure membership: gossip: secretKeys[0] is 8 bytes, want 16, 24 or 32`},
		{name: "6 gossip port missing", edit: func(p *checkParams) { p.RPC.MembershipPort, p.RPC.TenureMembershipPort = 0, 0 },
			wantErr: `tenure membership: gossip: port 0 of service history: want 1 to 65535 (tenureMembershipPort, or membershipPort when 0)`},
		{name: "6 gossip port too large", edit: func(p *checkParams) { p.RPC.TenureMembershipPort = 65536 },
			wantErr: `tenure membership: gossip: port 65536 of service history: want 1 to 65535 (tenureMembershipPort, or membershipPort when 0)`},
		{name: "7 bridge port equal", edit: func(p *checkParams) {
			p.Provider, p.Config.Placement, p.RPC.TenureMembershipPort = providerTenureBridge, placementRingcompat, 6934
		}, wantErr: `tenure membership: gossip: tenureMembershipPort 6934 of service history must differ from membershipPort`},
		{name: "7 bridge port unset", edit: func(p *checkParams) {
			p.Provider, p.Config.Placement, p.RPC.MembershipPort, p.RPC.TenureMembershipPort = providerTenureBridge, placementRingcompat, 0, 0
		}, wantErr: `tenure membership: gossip: port 0 of service history: want 1 to 65535 (tenureMembershipPort, or membershipPort when 0)`},
		{name: "8 kubernetes member ID", edit: func(p *checkParams) { kube(p, config.TenureKubernetes{Group: "t1"}) },
			wantErr: `tenure membership: kubernetes: memberID is empty and POD_NAME is not set`},
		{name: "9 kubernetes member ID name", edit: func(p *checkParams) { kube(p, config.TenureKubernetes{Group: "t1", MemberID: "Bad_ID"}) },
			wantErr: `tenure membership: kubernetes: k8s: invalid member ID "Bad_ID-history": must be a DNS-1123 subdomain`},
		{name: "9 kubernetes group", edit: func(p *checkParams) { kube(p, config.TenureKubernetes{Group: "T1", MemberID: "pod-a"}) },
			wantErr: `tenure membership: kubernetes: k8s: group "T1" is not a DNS-1123 label of at most 40 characters`},
		{name: "9 kubernetes namespace", edit: func(p *checkParams) { kube(p, config.TenureKubernetes{Namespace: "Temporal", MemberID: "pod-a"}) },
			wantErr: `tenure membership: kubernetes: k8s: namespace "Temporal" is not a DNS-1123 label`},
		{name: "9 kubernetes namespace from POD_NAMESPACE", edit: func(p *checkParams) {
			kube(p, config.TenureKubernetes{MemberID: "pod-a"})
			p.Getenv = func(k string) string { return map[string]string{"POD_NAMESPACE": "bad_ns"}[k] }
		}, wantErr: `tenure membership: kubernetes: k8s: namespace "bad_ns" is not a DNS-1123 label`},
		{name: "10 replica points", edit: func(p *checkParams) { p.ReplicaPoints = 0 },
			wantErr: `tenure membership: system.ringpopReplicaPoints is 0, want at least 1`},

		// Two failing rules report the earlier row.
		{name: "kind before replica points", edit: func(p *checkParams) { p.Config.Kind, p.ReplicaPoints = "zk", 0 },
			wantErr: `tenure membership: kind "zk": want "gossip" or "kubernetes"`},
		{name: "placement before profile", edit: func(p *checkParams) { p.Config.Placement, p.Config.Gossip.Profile = "x", "y" },
			wantErr: `tenure membership: placement "x": want "rendezvous" or "ringcompat"`},
		{name: "profile before keys", edit: func(p *checkParams) { p.Config.Gossip.Profile, p.Config.Gossip.SecretKeys = "y", []string{"!"} },
			wantErr: `tenure membership: gossip: profile "y": want "lan", "local" or "wan"`},
		{name: "keys before port", edit: func(p *checkParams) {
			p.Config.Gossip.SecretKeys, p.RPC.TenureMembershipPort, p.RPC.MembershipPort = []string{"!"}, 0, 0
		},
			wantErr: `tenure membership: gossip: secretKeys[0]: illegal base64 data at input byte 0`},
		{name: "member ID before replica points", edit: func(p *checkParams) {
			kube(p, config.TenureKubernetes{Group: "T1"})
			p.ReplicaPoints = 0
		}, wantErr: `tenure membership: kubernetes: memberID is empty and POD_NAME is not set`},
		{name: "names before replica points", edit: func(p *checkParams) {
			kube(p, config.TenureKubernetes{Group: "T1", MemberID: "pod-a"})
			p.ReplicaPoints = -1
		}, wantErr: `tenure membership: kubernetes: k8s: group "T1" is not a DNS-1123 label of at most 40 characters`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validCheckParams()
			tc.edit(&p)
			err := checkConfig(p)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.wantErr)
		})
	}
}
