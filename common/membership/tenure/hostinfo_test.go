package tenure

import (
	"testing"
	"time"

	"github.com/hmdsefi/tenure/core"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/util"
)

var testServicePorts = config.ServicePortMap{
	primitives.FrontendService: 7233,
	primitives.HistoryService:  7234,
	primitives.MatchingService: 7235,
	primitives.WorkerService:   7239,
}

// TestSelfMember checks AT-TMP-04: a host's tenure member is computed as Ringpop computes its
// address and labels.
func TestSelfMember(t *testing.T) {
	member := func(id, addr string, service primitives.ServiceName, port string) core.Member {
		return core.Member{
			ID:   id,
			Addr: addr,
			Meta: map[string]string{"role": string(service), "port": port},
			Slot: -1,
		}
	}
	cases := []struct {
		name      string
		service   primitives.ServiceName
		rpc       config.RPC
		broadcast string
		kind      string
		memberID  string
		want      core.Member
		wantErr   string
		wantIs    error
	}{
		{
			name:    "gossip on bindOnIP",
			service: primitives.FrontendService,
			rpc:     config.RPC{BindOnIP: "10.0.0.5"},
			kind:    kindGossip,
			want:    member("frontend@10.0.0.5:7233", "10.0.0.5:7233", primitives.FrontendService, "7233"),
		},
		{
			name:      "gossip on all interfaces with broadcastAddress",
			service:   primitives.HistoryService,
			rpc:       config.RPC{BindOnIP: "0.0.0.0"},
			broadcast: "10.0.0.9",
			kind:      kindGossip,
			want:      member("history@10.0.0.9:7234", "10.0.0.9:7234", primitives.HistoryService, "7234"),
		},
		{
			name:      "broadcastAddress overrides bindOnIP",
			service:   primitives.MatchingService,
			rpc:       config.RPC{BindOnIP: "10.0.0.5"},
			broadcast: "10.0.0.6",
			kind:      kindGossip,
			want:      member("matching@10.0.0.6:7235", "10.0.0.6:7235", primitives.MatchingService, "7235"),
		},
		{
			name:    "IPv6",
			service: primitives.HistoryService,
			rpc:     config.RPC{BindOnIP: "::1"},
			kind:    kindGossip,
			want:    member("history@[::1]:7234", "[::1]:7234", primitives.HistoryService, "7234"),
		},
		{
			name:    "bindOnLocalHost",
			service: primitives.WorkerService,
			rpc:     config.RPC{BindOnLocalHost: true},
			kind:    kindGossip,
			want:    member("worker@127.0.0.1:7239", "127.0.0.1:7239", primitives.WorkerService, "7239"),
		},
		{
			name:     "kubernetes",
			service:  primitives.HistoryService,
			rpc:      config.RPC{BindOnIP: "10.1.2.3"},
			kind:     kindKubernetes,
			memberID: "pod-a",
			want:     member("pod-a-history", "10.1.2.3:7234", primitives.HistoryService, "7234"),
		},
		{
			name:    "all interfaces without broadcastAddress",
			service: primitives.HistoryService,
			rpc:     config.RPC{BindOnIP: "0.0.0.0"},
			kind:    kindGossip,
			wantErr: "broadcastAddress required when listening on all interfaces (0.0.0.0/[::])",
		},
		{
			name:    "all IPv6 interfaces without broadcastAddress",
			service: primitives.HistoryService,
			rpc:     config.RPC{BindOnIP: "::"},
			kind:    kindKubernetes,
			wantErr: "broadcastAddress required when listening on all interfaces (0.0.0.0/[::])",
		},
		{
			name:      "malformed broadcastAddress",
			service:   primitives.HistoryService,
			rpc:       config.RPC{BindOnIP: "10.0.0.5"},
			broadcast: "10.0.0",
			kind:      kindGossip,
			wantErr:   `tenure membership: malformed broadcastAddress "10.0.0"`,
		},
		{
			name:    "bindOnLocalHost and bindOnIP",
			service: primitives.HistoryService,
			rpc:     config.RPC{BindOnLocalHost: true, BindOnIP: "10.0.0.5"},
			kind:    kindGossip,
			wantErr: "ListenIP failed: bindOnLocalHost and bindOnIP are mutually exclusive",
		},
		{
			name:    "bad bindOnIP",
			service: primitives.HistoryService,
			rpc:     config.RPC{BindOnIP: "not-an-ip"},
			kind:    kindGossip,
			wantErr: "ListenIP failed: unable to parse bindOnIP value",
		},
		{
			name:    "unknown service",
			service: primitives.InternalFrontendService,
			rpc:     config.RPC{BindOnIP: "10.0.0.5"},
			kind:    kindGossip,
			wantIs:  membership.ErrUnknownService,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := hostParams{
				Service:      tc.service,
				ServicePorts: testServicePorts,
				RPC:          &tc.rpc,
				Membership:   &config.Membership{BroadcastAddress: tc.broadcast},
			}
			got, err := selfMember(p, tc.kind, tc.memberID)
			info, infoErr := newHostInfoProvider(p)
			switch {
			case tc.wantErr != "":
				require.EqualError(t, err, tc.wantErr)
				require.EqualError(t, infoErr, tc.wantErr)
			case tc.wantIs != nil:
				require.ErrorIs(t, err, tc.wantIs)
				require.ErrorIs(t, infoErr, tc.wantIs)
			default:
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
				require.NoError(t, got.Validate())
				require.NoError(t, infoErr)
				require.Equal(t, tc.want.Addr, info.HostInfo().GetAddress())
				require.Equal(t, tc.want.Addr, info.HostInfo().Identity())
			}
		})
	}
}

func TestKubernetesMemberID(t *testing.T) {
	env := map[string]string{"POD_NAME": "pod-b"}
	getenv := func(k string) string { return env[k] }
	require.Equal(t, "pod-a", kubernetesMemberID(&config.TenureKubernetes{MemberID: "pod-a"}, getenv))
	require.Equal(t, "pod-b", kubernetesMemberID(&config.TenureKubernetes{}, getenv))
	require.Empty(t, kubernetesMemberID(&config.TenureKubernetes{}, func(string) string { return "" }))
}

// TestJoinTime checks AT-TMP-05's join-time part: JoinAt is the aligned join time at its whole
// second while it is less than 15 s ahead, as Ringpop sets startAt, and zero otherwise.
func TestJoinTime(t *testing.T) {
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		dynamicconfig.HistoryAlignMembershipChange.Key(): 10 * time.Second,
	}, log.NewNoopLogger())

	t0 := time.Date(2026, 12, 11, 10, 0, 3, 250000000, time.UTC)
	for _, p := range []time.Duration{0, 800 * time.Millisecond, 3 * time.Second, 6 * time.Second, 6749 * time.Millisecond} {
		want := time.Unix(util.NextAlignedTime(t0.Add(p), 10*time.Second).Unix(), 0)
		got := scheduledJoinAt(primitives.HistoryService, dc, p, t0)
		require.Equal(t, want, got, "propagation %v", p)
		require.True(t, got.After(t0), "propagation %v", p)
		require.Less(t, got.Sub(t0), 15*time.Second)
	}

	// 10:00:03.25 + 6.75 s is aligned already, so the join time is 10:00:20, 16.75 s ahead: zero.
	require.True(t, scheduledJoinAt(primitives.HistoryService, dc, 6750*time.Millisecond, t0).IsZero())
	require.True(t, scheduledJoinAt(primitives.HistoryService, dc, 12*time.Second, t0).IsZero())

	// From 10:00:05 any propagation of 5 s to 15 s gives 10:00:20, exactly 15 s ahead: zero.
	// One millisecond later it is 14.999 s ahead and kept.
	t5 := time.Date(2026, 12, 11, 10, 0, 5, 0, time.UTC)
	require.True(t, scheduledJoinAt(primitives.HistoryService, dc, 5*time.Second, t5).IsZero(), "exactly 15 s ahead")
	t5ms := t5.Add(time.Millisecond)
	require.Equal(t, time.Date(2026, 12, 11, 10, 0, 20, 0, time.UTC).Unix(),
		scheduledJoinAt(primitives.HistoryService, dc, 5*time.Second, t5ms).Unix(), "just under 15 s ahead")

	// No alignment for frontend, or with the setting at 0: zero.
	require.True(t, scheduledJoinAt(primitives.FrontendService, dc, time.Second, t0).IsZero())
	require.True(t, scheduledJoinAt(primitives.MatchingService, dc, time.Second, t0).IsZero())

	// joinAt itself: past, now, and whole seconds.
	require.True(t, joinAt(t0, t0).IsZero())
	require.True(t, joinAt(t0.Add(-time.Second), t0).IsZero())
	require.Equal(t, time.Unix(t0.Unix()+5, 0), joinAt(t0.Add(5*time.Second+500*time.Millisecond), t0))
	require.Equal(t, time.Unix(t0.Unix(), 0), joinAt(t0.Add(500*time.Millisecond), t0), "truncated to the whole second")
}
