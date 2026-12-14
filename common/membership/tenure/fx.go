package tenure

import (
	"encoding/base64"
	"fmt"

	"github.com/hmdsefi/tenure/k8s"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/primitives"
	"k8s.io/client-go/kubernetes"
)

const (
	// ProviderTenure selects tenure membership in global.membership.provider.
	ProviderTenure = "tenure"
	// providerTenureBridge is the provider of plan 4.1's bridge, which runs Ringpop and tenure
	// gossip side by side. The configuration check knows its rules already.
	providerTenureBridge = "tenure-bridge"

	placementRendezvous = "rendezvous"
	placementRingcompat = "ringcompat"

	profileLAN   = "lan"
	profileLocal = "local"
	profileWAN   = "wan"

	podNamespaceEnv  = "POD_NAMESPACE"
	defaultNamespace = "default"
	defaultGroup     = "temporal"
)

// checkParams holds what checkConfig checks.
type checkParams struct {
	Provider      string
	Config        *config.TenureMembership
	Service       primitives.ServiceName
	RPC           *config.RPC
	ReplicaPoints int
	Getenv        func(string) string
}

// checkConfig checks a host's tenure membership configuration and returns an error for the
// first rule that fails, in this order: the kind, the placement, ringcompat placement for the
// bridge, the gossip profile, the gossip secret keys, the gossip port, a bridge gossip port
// distinct from membershipPort, the Kubernetes member ID, the names the Kubernetes adapter can
// hold, and system.ringpopReplicaPoints. Every message starts with "tenure membership: ".
func checkConfig(p checkParams) error {
	cfg := p.Config
	switch cfg.Kind {
	case kindGossip, kindKubernetes:
	default:
		return fmt.Errorf("tenure membership: kind %q: want %q or %q", cfg.Kind, kindGossip, kindKubernetes)
	}
	switch cfg.Placement {
	case "", placementRendezvous, placementRingcompat:
	default:
		return fmt.Errorf("tenure membership: placement %q: want %q or %q", cfg.Placement, placementRendezvous, placementRingcompat)
	}
	if p.Provider == providerTenureBridge && cfg.Placement != placementRingcompat {
		return fmt.Errorf("tenure membership: provider %q needs placement %q", providerTenureBridge, placementRingcompat)
	}
	if cfg.Kind == kindGossip {
		if err := checkGossip(p); err != nil {
			return err
		}
	}
	if cfg.Kind == kindKubernetes {
		memberID := kubernetesMemberID(&cfg.Kubernetes, p.Getenv)
		if memberID == "" {
			return fmt.Errorf("tenure membership: kubernetes: memberID is empty and %s is not set", podNameEnv)
		}
		adapter := k8s.New(&kubernetes.Clientset{}, kubernetesNamespace(&cfg.Kubernetes, p.Getenv), kubernetesGroup(&cfg.Kubernetes))
		if err := adapter.CheckNames(nil, kubernetesID(memberID, p.Service)); err != nil {
			return fmt.Errorf("tenure membership: kubernetes: %w", err)
		}
	}
	if p.ReplicaPoints < 1 {
		return fmt.Errorf("tenure membership: system.ringpopReplicaPoints is %d, want at least 1", p.ReplicaPoints)
	}
	return nil
}

// checkGossip checks the gossip rows of checkConfig: profile, secret keys, port and the
// bridge's port.
func checkGossip(p checkParams) error {
	g := &p.Config.Gossip
	if _, err := gossipProfile(g.Profile); err != nil {
		return err
	}
	if _, err := decodeSecretKeys(g.SecretKeys); err != nil {
		return err
	}
	port := gossipPort(p.RPC)
	if port < 1 || port > 65535 {
		return fmt.Errorf("tenure membership: gossip: port %d of service %s: want 1 to 65535 (tenureMembershipPort, or membershipPort when 0)", port, p.Service)
	}
	if p.Provider == providerTenureBridge && p.RPC.TenureMembershipPort == p.RPC.MembershipPort {
		return fmt.Errorf("tenure membership: gossip: tenureMembershipPort %d of service %s must differ from membershipPort", p.RPC.TenureMembershipPort, p.Service)
	}
	return nil
}

// decodeSecretKeys decodes base64 AES keys of 16, 24 or 32 bytes.
func decodeSecretKeys(keys []string) ([][]byte, error) {
	var out [][]byte
	for i, k := range keys {
		b, err := base64.StdEncoding.DecodeString(k)
		if err != nil {
			return nil, fmt.Errorf("tenure membership: gossip: secretKeys[%d]: %w", i, err)
		}
		switch len(b) {
		case 16, 24, 32:
		default:
			return nil, fmt.Errorf("tenure membership: gossip: secretKeys[%d] is %d bytes, want 16, 24 or 32", i, len(b))
		}
		out = append(out, b)
	}
	return out, nil
}

// gossipPort returns the port a service gossips on: tenureMembershipPort, or membershipPort
// when that is 0.
func gossipPort(rpc *config.RPC) int {
	if rpc.TenureMembershipPort != 0 {
		return rpc.TenureMembershipPort
	}
	return rpc.MembershipPort
}

// kubernetesNamespace returns the configured namespace, else POD_NAMESPACE, else "default".
func kubernetesNamespace(cfg *config.TenureKubernetes, getenv func(string) string) string {
	if cfg.Namespace != "" {
		return cfg.Namespace
	}
	if ns := getenv(podNamespaceEnv); ns != "" {
		return ns
	}
	return defaultNamespace
}

// kubernetesGroup returns the configured group, else "temporal".
func kubernetesGroup(cfg *config.TenureKubernetes) string {
	if cfg.Group != "" {
		return cfg.Group
	}
	return defaultGroup
}

// kubernetesID returns the Kubernetes member ID of a host's service.
func kubernetesID(memberID string, service primitives.ServiceName) string {
	return memberID + "-" + string(service)
}
