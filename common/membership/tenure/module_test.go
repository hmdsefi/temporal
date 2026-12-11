package tenure

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
	"go.uber.org/fx"
	"go.uber.org/mock/gomock"
	"gopkg.in/yaml.v3"
)

// moduleApp builds an fx app of MembershipModule for one service with the given configuration,
// as a service's fx graph supplies it, plus extra options.
func moduleApp(t *testing.T, membershipCfg config.Membership, service primitives.ServiceName, rpc config.RPC, ports config.ServicePortMap, extra ...fx.Option) (*fx.App, membership.Monitor, membership.HostInfoProvider) {
	t.Helper()
	var mon membership.Monitor
	var hip membership.HostInfoProvider
	opts := []fx.Option{
		fx.NopLogger,
		fx.Supply(&membershipCfg, service, ports, &rpc),
		fx.Provide(
			func() log.Logger { return log.NewTestLogger() },
			func() *dynamicconfig.Collection { return dynamicconfig.NewNoopCollection() },
			func() *cluster.Config { return &cluster.Config{} },
		),
		MembershipModule,
		fx.Populate(&mon, &hip),
	}
	app := fx.New(append(opts, extra...)...)
	require.NoError(t, app.Err())
	return app, mon, hip
}

func gossipModuleConfig(port int) (config.Membership, config.RPC) {
	return config.Membership{
		MaxJoinDuration: 2 * time.Second,
		Provider:        ProviderTenure,
		Tenure: config.TenureMembership{
			Kind:      kindGossip,
			Placement: placementRingcompat,
			Gossip: config.TenureGossip{
				Profile: profileLocal,
				Cluster: fmt.Sprintf("tenure-test-%08x", rand.Uint32()),
				Seeds:   []string{"127.0.0.1:" + strconv.Itoa(port)},
			},
		},
	}, config.RPC{
		BindOnIP:             "127.0.0.1",
		GRPCPort:             port,
		TenureMembershipPort: port,
	}
}

// TestModuleStarts checks AT-TMP-02's valid configurations: the module starts from a valid
// gossip configuration, and from a valid Kubernetes one against a real cluster.
func TestModuleStarts(t *testing.T) {
	t.Run("gossip", func(t *testing.T) {
		port := freeGossipPort(t)
		cfg, rpc := gossipModuleConfig(port)
		service := primitives.HistoryService
		app, mon, hip := moduleApp(t, cfg, service, rpc, config.ServicePortMap{service: port, primitives.MatchingService: 7235})
		require.IsType(t, &monitor{}, mon)
		addr := "127.0.0.1:" + strconv.Itoa(port)
		require.Equal(t, addr, hip.HostInfo().GetAddress())

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, app.Start(ctx))
		mon.Start()
		require.NoError(t, mon.WaitUntilInitialized(ctx))
		r, err := mon.GetResolver(service)
		require.NoError(t, err)
		h, err := r.Lookup("key")
		require.NoError(t, err)
		require.Equal(t, addr, h.GetAddress())
		_, err = mon.GetResolver(primitives.MatchingService)
		require.NoError(t, err)
		require.Equal(t, placementRingcompat, r.(*resolver).placement)
		require.NoError(t, app.Stop(ctx))
		require.Empty(t, r.Members(), "the stop hook stops the monitor")
	})

	t.Run("kubernetes", func(t *testing.T) {
		path := os.Getenv(kubeconfigEnv)
		if path == "" {
			t.Skipf("%s is not set", kubeconfigEnv)
		}
		t.Setenv("POD_NAME", fmt.Sprintf("pod-%08x", rand.Uint32()))
		service := primitives.FrontendService
		cfg := config.Membership{
			MaxJoinDuration: 10 * time.Second,
			Provider:        ProviderTenure,
			Tenure: config.TenureMembership{
				Kind:       kindKubernetes,
				Kubernetes: config.TenureKubernetes{Group: "t1", Namespace: "default", Kubeconfig: path},
			},
		}
		app, mon, _ := moduleApp(t, cfg, service, config.RPC{BindOnIP: "10.1.2.3", GRPCPort: 7233}, config.ServicePortMap{service: 7233})
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, app.Start(ctx))
		mon.Start()
		require.NoError(t, mon.WaitUntilInitialized(ctx))
		r, err := mon.GetResolver(service)
		require.NoError(t, err)
		require.Contains(t, memberAddrs(r), "10.1.2.3:7233")
		require.NoError(t, app.Stop(ctx))
	})

	t.Run("invalid configuration", func(t *testing.T) {
		cfg, rpc := gossipModuleConfig(7000)
		cfg.Tenure.Placement = "hashring"
		app := fx.New(
			fx.NopLogger,
			fx.Supply(&cfg, primitives.HistoryService, config.ServicePortMap{primitives.HistoryService: 7000}, &rpc),
			fx.Provide(
				func() log.Logger { return log.NewNoopLogger() },
				func() *dynamicconfig.Collection { return dynamicconfig.NewNoopCollection() },
			),
			MembershipModule,
			fx.Invoke(func(membership.Monitor) {}),
		)
		require.ErrorContains(t, app.Err(), `tenure membership: placement "hashring": want "rendezvous" or "ringcompat"`)
	})
}

// TestNoClusterMetadata checks AT-TMP-14's last part: a ClusterMetadataManager that fails on any
// call stays uncalled through start, a lookup and stop.
func TestNoClusterMetadata(t *testing.T) {
	ctrl := gomock.NewController(t) // no expectations: any call fails the test
	mgr := persistence.NewMockClusterMetadataManager(ctrl)
	port := freeGossipPort(t)
	cfg, rpc := gossipModuleConfig(port)
	service := primitives.MatchingService
	app, mon, _ := moduleApp(t, cfg, service, rpc, config.ServicePortMap{service: port},
		fx.Supply(fx.Annotate(mgr, fx.As(new(persistence.ClusterMetadataManager)))),
		fx.Invoke(func(persistence.ClusterMetadataManager) {}),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, app.Start(ctx))
	mon.Start()
	r, err := mon.GetResolver(service)
	require.NoError(t, err)
	_, err = r.Lookup("key")
	require.NoError(t, err)
	require.NoError(t, app.Stop(ctx))
	ctrl.Finish()
}

// TestBenchmarkConfigurations checks AT-TMP-17: the four benchmark membership configurations
// (TMP-710) load, pass the configuration check for every service, and select what their names
// say.
func TestBenchmarkConfigurations(t *testing.T) {
	cases := []struct {
		name      string
		provider  string
		kind      string
		placement string
	}{
		{"ringpop", "ringpop", "", ""},
		{"tenure-k8s", ProviderTenure, kindKubernetes, placementRendezvous},
		{"tenure-gossip", ProviderTenure, kindGossip, placementRendezvous},
		{"tenure-k8s-ringcompat", ProviderTenure, kindKubernetes, placementRingcompat},
	}
	getenv := func(k string) string { return map[string]string{"POD_NAME": "bench-0", "POD_NAMESPACE": "temporal"}[k] }
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join("testdata", "benchmarks", tc.name+".yaml"))
			require.NoError(t, err)
			var cfg config.Config
			require.NoError(t, yaml.Unmarshal(data, &cfg))
			m := cfg.Global.Membership
			require.Equal(t, tc.provider, m.Provider)
			require.Len(t, cfg.Services, 4)
			if tc.provider != ProviderTenure {
				return
			}
			require.Equal(t, tc.kind, m.Tenure.Kind)
			placement := m.Tenure.Placement
			if placement == "" {
				placement = placementRendezvous
			}
			require.Equal(t, tc.placement, placement)
			ports := config.ServicePortMap{}
			for name, svc := range cfg.Services {
				ports[primitives.ServiceName(name)] = svc.RPC.GRPCPort
			}
			for name, svc := range cfg.Services {
				rpc := svc.RPC
				require.NoError(t, checkConfig(checkParams{
					Provider:      m.Provider,
					Config:        &m.Tenure,
					Service:       primitives.ServiceName(name),
					RPC:           &rpc,
					ReplicaPoints: 100,
					Getenv:        getenv,
				}), name)
				p := hostParams{Service: primitives.ServiceName(name), ServicePorts: ports, RPC: &rpc, Membership: &m}
				self, err := selfMember(p, m.Tenure.Kind, kubernetesMemberID(&m.Tenure.Kubernetes, getenv))
				require.NoError(t, err, name)
				require.NoError(t, self.Validate(), name)
				if m.Tenure.Kind == kindGossip {
					_, err := gossipConfig(membershipParams{hostParams: p, Logger: log.NewNoopLogger(), Getenv: getenv}, nil)
					require.NoError(t, err, name)
				}
			}
		})
	}
}

// TestModuleWiring checks what the module passes on: the current cluster's ID to the gossip
// label, the aligned join time, the placement and maxJoinDuration to the monitor.
func TestModuleWiring(t *testing.T) {
	got := captureGossip(t)
	port := freeGossipPort(t)
	cfg, rpc := gossipModuleConfig(port)
	cfg.Tenure.Gossip.Cluster = ""
	cfg.MaxJoinDuration = 7 * time.Second
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		dynamicconfig.HistoryAlignMembershipChange.Key(): 10 * time.Second,
		dynamicconfig.RingpopReplicaPoints.Key():         42,
	}, log.NewNoopLogger())
	now := time.Date(2026, 12, 11, 10, 0, 3, 0, time.UTC)
	m, err := newModuleMonitor(moduleParams{
		Config:         &cfg,
		ServiceName:    primitives.HistoryService,
		ServicePortMap: config.ServicePortMap{primitives.HistoryService: port},
		RPCConfig:      &rpc,
		Logger:         log.NewNoopLogger(),
		DC:             dc,
		ClusterMetadata: &cluster.Config{
			CurrentClusterName: "active",
			ClusterInformation: map[string]cluster.ClusterInformation{"active": {ClusterID: "abc"}},
		},
	}, func(string) string { return "" }, now)
	require.NoError(t, err)
	require.Len(t, *got, 1)
	require.Equal(t, "temporal-abc", (*got)[0].Cluster)
	require.Equal(t, time.Date(2026, 12, 11, 10, 0, 10, 0, time.UTC), m.joinTime.UTC())
	require.Equal(t, 7*time.Second, m.maxJoinDuration)
	r := m.resolvers[primitives.HistoryService]
	require.Equal(t, placementRingcompat, r.placement)
	require.Equal(t, 42, r.replicaPoints)
	require.Equal(t, "history@127.0.0.1:"+strconv.Itoa(port), m.self.ID)
}
