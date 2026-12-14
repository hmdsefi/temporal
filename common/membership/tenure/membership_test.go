package tenure

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	tenureapi "github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/gossip"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/await"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// kubeconfigEnv names the variable holding the kubeconfig of a test cluster, such as a kind
// cluster. Tests that need Kubernetes skip when it is empty.
const kubeconfigEnv = "TENURE_TEST_KUBECONFIG"

func gossipParams(rpc config.RPC, broadcast string, g config.TenureGossip, metadata *cluster.Config) membershipParams {
	return membershipParams{
		hostParams: hostParams{
			Service:      primitives.WorkerService,
			ServicePorts: testServicePorts,
			RPC:          &rpc,
			Membership: &config.Membership{
				BroadcastAddress: broadcast,
				Provider:         ProviderTenure,
				Tenure:           config.TenureMembership{Kind: kindGossip, Gossip: g},
			},
		},
		ClusterMetadata: metadata,
		Logger:          log.NewNoopLogger(),
		Getenv:          func(string) string { return "" },
	}
}

// captureGossip replaces newGossip for the test and returns the configurations it was given.
func captureGossip(t *testing.T) *[]gossip.Config {
	var got []gossip.Config
	orig := newGossip
	t.Cleanup(func() { newGossip = orig })
	newGossip = func(cfg gossip.Config) (tenureapi.Membership, error) {
		got = append(got, cfg)
		return orig(cfg)
	}
	return &got
}

// TestGossipConfig checks AT-TMP-14's gossip cases.
func TestGossipConfig(t *testing.T) {
	withID := func(id string) *cluster.Config {
		return &cluster.Config{
			CurrentClusterName: "active",
			ClusterInformation: map[string]cluster.ClusterInformation{"active": {ClusterID: id}, "other": {ClusterID: "xyz"}},
		}
	}
	cases := []struct {
		name     string
		rpc      config.RPC
		gossip   config.TenureGossip
		metadata *cluster.Config
		want     gossip.Config
	}{
		{
			name: "all interfaces with broadcastAddress",
			rpc:  config.RPC{BindOnIP: "0.0.0.0", MembershipPort: 6934, TenureMembershipPort: 6939},
			gossip: config.TenureGossip{
				Seeds:      []string{"10.0.0.5:6939", "10.0.0.6:6939"},
				SecretKeys: []string{key16},
			},
			want: gossip.Config{
				BindAddr:      "0.0.0.0:6939",
				AdvertiseAddr: "10.0.0.5:6939",
				Seeds:         []string{"10.0.0.5:6939", "10.0.0.6:6939"},
				Profile:       gossip.LAN,
				Cluster:       "temporal",
				SecretKeys:    [][]byte{[]byte("0123456789abcdef")},
			},
		},
		{
			name:     "cluster ID",
			rpc:      config.RPC{BindOnIP: "0.0.0.0", TenureMembershipPort: 6939},
			gossip:   config.TenureGossip{Profile: profileWAN},
			metadata: withID("abc"),
			want: gossip.Config{
				BindAddr:      "0.0.0.0:6939",
				AdvertiseAddr: "10.0.0.5:6939",
				Profile:       gossip.WAN,
				Cluster:       "temporal-abc",
			},
		},
		{
			name:     "metadata without ID",
			rpc:      config.RPC{BindOnIP: "10.0.0.5", TenureMembershipPort: 6939},
			gossip:   config.TenureGossip{Profile: profileLocal},
			metadata: withID(""),
			want: gossip.Config{
				BindAddr:      "10.0.0.5:6939",
				AdvertiseAddr: "10.0.0.5:6939",
				Profile:       gossip.Local,
				Cluster:       "temporal",
			},
		},
		{
			name:     "configured cluster wins",
			rpc:      config.RPC{BindOnIP: "0.0.0.0", TenureMembershipPort: 6939},
			gossip:   config.TenureGossip{Cluster: "prod-east"},
			metadata: withID("abc"),
			want: gossip.Config{
				BindAddr:      "0.0.0.0:6939",
				AdvertiseAddr: "10.0.0.5:6939",
				Cluster:       "prod-east",
			},
		},
		{
			name: "fallback to membershipPort",
			rpc:  config.RPC{BindOnIP: "0.0.0.0", MembershipPort: 6934},
			want: gossip.Config{
				BindAddr:      "0.0.0.0:6934",
				AdvertiseAddr: "10.0.0.5:6934",
				Cluster:       "temporal",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := captureGossip(t)
			p := gossipParams(tc.rpc, "10.0.0.5", tc.gossip, tc.metadata)
			m, err := newMembership(p)
			require.NoError(t, err)
			require.IsType(t, &gossip.Membership{}, m)
			require.Len(t, *got, 1)
			cfg := (*got)[0]
			require.NotNil(t, cfg.Logger)
			cfg.Logger = nil
			require.Equal(t, tc.want, cfg)
		})
	}

	t.Run("seeds are copied", func(t *testing.T) {
		got := captureGossip(t)
		seeds := []string{"10.0.0.5:6939"}
		p := gossipParams(config.RPC{BindOnIP: "10.0.0.5", TenureMembershipPort: 6939}, "", config.TenureGossip{Seeds: seeds}, nil)
		_, err := newMembership(p)
		require.NoError(t, err)
		seeds[0] = "changed"
		require.Equal(t, []string{"10.0.0.5:6939"}, (*got)[0].Seeds)
	})

	t.Run("all interfaces without broadcastAddress", func(t *testing.T) {
		captureGossip(t)
		p := gossipParams(config.RPC{BindOnIP: "0.0.0.0", TenureMembershipPort: 6939}, "", config.TenureGossip{}, nil)
		_, err := newMembership(p)
		require.EqualError(t, err, "broadcastAddress required when listening on all interfaces (0.0.0.0/[::])")
	})

	t.Run("gossip error", func(t *testing.T) {
		got := captureGossip(t)
		_ = got
		p := gossipParams(config.RPC{BindOnIP: "10.0.0.5", TenureMembershipPort: 6939}, "", config.TenureGossip{Seeds: []string{""}}, nil)
		_, err := newMembership(p)
		require.EqualError(t, err, "tenure membership: gossip: Seeds[0] is empty")
	})

	t.Run("logger forwards to Temporal's logger", func(t *testing.T) {
		got := captureGossip(t)
		rec := &recordingLogger{Logger: log.NewNoopLogger()}
		p := gossipParams(config.RPC{BindOnIP: "10.0.0.5", TenureMembershipPort: 6939}, "", config.TenureGossip{}, nil)
		p.Logger = rec
		_, err := newMembership(p)
		require.NoError(t, err)
		(*got)[0].Logger.Warn("gossip: name conflict", slog.String("name", "x"))
		require.Equal(t, []string{"warn gossip: name conflict"}, rec.lines)
	})
}

// recordingLogger records the level and message of every line.
type recordingLogger struct {
	log.Logger
	lines []string
}

func (r *recordingLogger) Debug(msg string, _ ...tag.Tag) { r.lines = append(r.lines, "debug "+msg) }
func (r *recordingLogger) Info(msg string, _ ...tag.Tag)  { r.lines = append(r.lines, "info "+msg) }
func (r *recordingLogger) Warn(msg string, _ ...tag.Tag)  { r.lines = append(r.lines, "warn "+msg) }
func (r *recordingLogger) Error(msg string, _ ...tag.Tag) { r.lines = append(r.lines, "error "+msg) }

// stubMembership is a tenure.Membership with no other interface.
type stubMembership struct{}

func (stubMembership) Join(context.Context, core.Member) error { return nil }
func (stubMembership) Watch(context.Context) (<-chan core.View, error) {
	return nil, errors.New("stub")
}
func (stubMembership) SetDraining(context.Context, bool) error      { return nil }
func (stubMembership) Leave(context.Context) error                  { return nil }
func (stubPropagation) Propagation() time.Duration                  { return time.Second }
func (stubLeaveScheduler) LeaveAt(context.Context, time.Time) error { return nil }
func (stubBoth) LeaveAt(context.Context, time.Time) error           { return nil }

type (
	stubPropagation    struct{ stubMembership }
	stubLeaveScheduler struct{ stubMembership }
	stubBoth           struct{ stubPropagation }
)

// TestMembershipInterfaces checks AT-TMP-12's missing-LeaveAt case: a membership that cannot
// estimate propagation or schedule a leave is refused.
func TestMembershipInterfaces(t *testing.T) {
	cases := []struct {
		name    string
		m       tenureapi.Membership
		wantErr string
	}{
		{"neither", stubMembership{}, "tenure membership: gossip membership does not implement PropagationEstimator"},
		{"no Propagation", stubLeaveScheduler{}, "tenure membership: gossip membership does not implement PropagationEstimator"},
		{"no LeaveAt", stubPropagation{}, "tenure membership: gossip membership does not implement LeaveScheduler"},
		{"both", stubBoth{}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			orig := newGossip
			t.Cleanup(func() { newGossip = orig })
			newGossip = func(gossip.Config) (tenureapi.Membership, error) { return tc.m, nil }
			m, err := newMembership(gossipParams(config.RPC{BindOnIP: "10.0.0.5", TenureMembershipPort: 6939}, "", config.TenureGossip{}, nil))
			if tc.wantErr == "" {
				require.NoError(t, err)
				require.Equal(t, tc.m, m)
				return
			}
			require.EqualError(t, err, tc.wantErr)
			require.Nil(t, m)
		})
	}

	t.Run("kubernetes", func(t *testing.T) {
		orig := newKubernetes
		t.Cleanup(func() { newKubernetes = orig })
		newKubernetes = func(*rest.Config, string, string, *slog.Logger) (tenureapi.Membership, error) {
			return stubPropagation{}, nil
		}
		path := writeKubeconfig(t, "https://127.0.0.1:1")
		_, err := newMembership(kubernetesParams(path, "pod-a"))
		require.EqualError(t, err, "tenure membership: kubernetes membership does not implement LeaveScheduler")
	})
}

func kubernetesParams(kubeconfig, memberID string) membershipParams {
	return membershipParams{
		hostParams: hostParams{
			Service:      primitives.HistoryService,
			ServicePorts: testServicePorts,
			RPC:          &config.RPC{BindOnIP: "127.0.0.1"},
			Membership: &config.Membership{
				Provider: ProviderTenure,
				Tenure: config.TenureMembership{
					Kind:       kindKubernetes,
					Kubernetes: config.TenureKubernetes{Group: "t1", MemberID: memberID, Kubeconfig: kubeconfig},
				},
			},
		},
		Logger: log.NewNoopLogger(),
		Getenv: func(string) string { return "" },
	}
}

// writeKubeconfig writes a kubeconfig for server and returns its path.
func writeKubeconfig(t *testing.T, server string) string {
	path := t.TempDir() + "/kubeconfig"
	content := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
    server: %s
contexts:
- name: c
  context:
    cluster: c
    user: u
current-context: c
users:
- name: u
  user:
    token: t
`, server)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

// captureKubernetes replaces newKubernetes for the test and returns the REST configurations,
// namespaces and groups it was given.
func captureKubernetes(t *testing.T) *[]*rest.Config {
	var got []*rest.Config
	orig := newKubernetes
	t.Cleanup(func() { newKubernetes = orig })
	newKubernetes = func(rc *rest.Config, ns, group string, l *slog.Logger) (tenureapi.Membership, error) {
		got = append(got, rc)
		return orig(rc, ns, group, l)
	}
	return &got
}

func TestKubernetesRESTConfig(t *testing.T) {
	got := captureKubernetes(t)
	path := writeKubeconfig(t, "https://10.9.8.7:6443")
	m, err := newMembership(kubernetesParams(path, "pod-a"))
	require.NoError(t, err)
	require.NotNil(t, m)
	require.Len(t, *got, 1)
	rc := (*got)[0]
	require.Equal(t, "https://10.9.8.7:6443", rc.Host)
	require.InDelta(t, 50, rc.QPS, 0)
	require.Equal(t, 100, rc.Burst)

	_, err = newMembership(kubernetesParams(t.TempDir()+"/missing", "pod-a"))
	require.ErrorContains(t, err, "tenure membership: kubernetes: ")

	// Without a kubeconfig, outside a cluster: the in-cluster configuration fails.
	if os.Getenv("KUBERNETES_SERVICE_HOST") == "" {
		_, err = newMembership(kubernetesParams("", "pod-a"))
		require.ErrorIs(t, err, rest.ErrNotInCluster)
	}
}

// TestKubernetesMembership checks AT-TMP-14's Kubernetes join against a real cluster, such as
// kind: the host's member Lease appears with its record and is kept alive without a session.
// It needs TENURE_TEST_KUBECONFIG.
func TestKubernetesMembership(t *testing.T) {
	path := os.Getenv(kubeconfigEnv)
	if path == "" {
		t.Skipf("%s is not set", kubeconfigEnv)
	}
	got := captureKubernetes(t)
	pod := fmt.Sprintf("pod-%08x", rand.Uint32())
	p := kubernetesParams(path, pod)
	m, err := newMembership(p)
	require.NoError(t, err)
	rc := (*got)[0]
	require.InDelta(t, 50, rc.QPS, 0)
	require.Equal(t, 100, rc.Burst)

	self, err := selfMember(p.hostParams, kindKubernetes, pod)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	require.NoError(t, m.Join(ctx, self))
	defer func() { require.NoError(t, m.Leave(context.Background())) }()

	client, err := kubernetes.NewForConfig(rc)
	require.NoError(t, err)
	name := "t1-member-" + pod + "-history"
	lease, err := client.CoordinationV1().Leases("default").Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Nil(t, lease.Spec.HolderIdentity, "no session holds the member Lease")
	require.Contains(t, lease.Annotations["tenure.member"], self.Addr)
	first := lease.Spec.RenewTime
	require.NotNil(t, first)

	await.RequireTrue(t, func() bool {
		l, err := client.CoordinationV1().Leases("default").Get(ctx, name, metav1.GetOptions{})
		return err == nil && l.Spec.RenewTime != nil && l.Spec.RenewTime.After(first.Time)
	}, 30*time.Second, 200*time.Millisecond)

	views, err := m.Watch(ctx)
	require.NoError(t, err)
	await.RequireTrue(t, func() bool {
		select {
		case v := <-views:
			for _, mem := range v.Members {
				if mem.ID == self.ID {
					return mem.Addr == self.Addr
				}
			}
		default:
		}
		return false
	}, 30*time.Second, 100*time.Millisecond)
}
