package tenure

import (
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strconv"

	tenureapi "github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/gossip"
	"github.com/hmdsefi/tenure/k8s"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// ringpopAppName is the name Ringpop gives its application, and so the gossip cluster label a
// host uses when none is configured.
const ringpopAppName = "temporal"

// membershipParams holds what a host's tenure membership is built from.
type membershipParams struct {
	hostParams
	// ClusterMetadata gives the current cluster's ID for the default gossip cluster label.
	// It may be nil.
	ClusterMetadata *cluster.Config
	Logger          log.Logger
	Getenv          func(string) string
}

var (
	// newGossip builds gossip membership. Tests replace it to see the configuration and to
	// stub the membership.
	newGossip = func(cfg gossip.Config) (tenureapi.Membership, error) {
		return gossip.Members(cfg)
	}

	// newKubernetes builds Kubernetes membership, the adapter held only as a
	// tenure.Membership. Tests replace it to see the configuration and to stub the membership.
	newKubernetes = func(rc *rest.Config, namespace, group string, logger *slog.Logger) (tenureapi.Membership, error) {
		client, err := kubernetes.NewForConfig(rc)
		if err != nil {
			return nil, err
		}
		return k8s.New(client, namespace, group, k8s.WithLogger(logger)), nil
	}
)

// newMembership builds the host's tenure membership from its configuration, which checkConfig
// has accepted. It returns an error when the membership cannot estimate propagation or
// schedule a leave. It touches no cluster_membership table.
func newMembership(p membershipParams) (tenureapi.Membership, error) {
	cfg := &p.Membership.Tenure
	logger := log.NewSlogLogger(log.With(p.Logger, tag.NewStringTag("component", "tenure-membership"), tag.NewStringTag("membership-kind", cfg.Kind)))
	var m tenureapi.Membership
	switch cfg.Kind {
	case kindGossip:
		gc, err := gossipConfig(p, logger)
		if err != nil {
			return nil, err
		}
		if m, err = newGossip(gc); err != nil {
			return nil, fmt.Errorf("tenure membership: %w", err)
		}
	case kindKubernetes:
		rc, err := kubernetesRESTConfig(cfg.Kubernetes.Kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("tenure membership: kubernetes: %w", err)
		}
		m, err = newKubernetes(rc, kubernetesNamespace(&cfg.Kubernetes, p.Getenv), kubernetesGroup(&cfg.Kubernetes), logger)
		if err != nil {
			return nil, fmt.Errorf("tenure membership: kubernetes: %w", err)
		}
	default:
		return nil, fmt.Errorf("tenure membership: kind %q: want %q or %q", cfg.Kind, kindGossip, kindKubernetes)
	}
	if err := checkInterfaces(cfg.Kind, m); err != nil {
		return nil, err
	}
	return m, nil
}

// checkInterfaces returns an error when m is not a tenure.PropagationEstimator or not a
// tenure.LeaveScheduler, checked in that order.
func checkInterfaces(kind string, m tenureapi.Membership) error {
	if _, ok := m.(tenureapi.PropagationEstimator); !ok {
		return fmt.Errorf("tenure membership: %s membership does not implement PropagationEstimator", kind)
	}
	if _, ok := m.(tenureapi.LeaveScheduler); !ok {
		return fmt.Errorf("tenure membership: %s membership does not implement LeaveScheduler", kind)
	}
	return nil
}

// gossipConfig returns the gossip configuration of a host: it listens on its listen IP and
// gossip port, advertises its broadcast IP and gossip port, joins through the configured seeds,
// and labels its messages with the configured cluster or Ringpop's application name.
func gossipConfig(p membershipParams, logger *slog.Logger) (gossip.Config, error) {
	g := &p.Membership.Tenure.Gossip
	profile, err := gossipProfile(g.Profile)
	if err != nil {
		return gossip.Config{}, err
	}
	keys, err := decodeSecretKeys(g.SecretKeys)
	if err != nil {
		return gossip.Config{}, err
	}
	bindIP, err := listenIP(p.RPC)
	if err != nil {
		return gossip.Config{}, err
	}
	advertiseIP, err := broadcastIP(p.RPC, p.Membership.BroadcastAddress)
	if err != nil {
		return gossip.Config{}, err
	}
	port := strconv.Itoa(gossipPort(p.RPC))
	return gossip.Config{
		BindAddr:      net.JoinHostPort(bindIP.String(), port),
		AdvertiseAddr: net.JoinHostPort(advertiseIP.String(), port),
		Seeds:         slices.Clone(g.Seeds),
		Profile:       profile,
		Cluster:       gossipCluster(g.Cluster, p.ClusterMetadata),
		SecretKeys:    keys,
		Logger:        logger,
	}, nil
}

// gossipProfile maps a configured profile to gossip's; "" is "lan".
func gossipProfile(profile string) (gossip.Profile, error) {
	switch profile {
	case "", profileLAN:
		return gossip.LAN, nil
	case profileLocal:
		return gossip.Local, nil
	case profileWAN:
		return gossip.WAN, nil
	default:
		return 0, fmt.Errorf("tenure membership: gossip: profile %q: want %q, %q or %q", profile, profileLAN, profileLocal, profileWAN)
	}
}

// gossipCluster returns the configured cluster label, or Ringpop's application name: "temporal"
// followed by "-" and the current cluster's ID when the cluster has one.
func gossipCluster(configured string, metadata *cluster.Config) string {
	if configured != "" {
		return configured
	}
	if metadata != nil {
		if id := metadata.ClusterInformation[metadata.CurrentClusterName].ClusterID; id != "" {
			return ringpopAppName + "-" + id
		}
	}
	return ringpopAppName
}

// kubernetesRESTConfig returns the client configuration for the Kubernetes adapter: the
// in-cluster configuration, or the kubeconfig file at path, through k8s.RESTConfig.
func kubernetesRESTConfig(path string) (*rest.Config, error) {
	if path == "" {
		return k8s.RESTConfig(rest.InClusterConfig())
	}
	return k8s.RESTConfig(clientcmd.BuildConfigFromFlags("", path))
}
