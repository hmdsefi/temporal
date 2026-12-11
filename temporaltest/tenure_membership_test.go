package temporaltest_test

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/common/membership/tenure/tenuretest"
	"go.temporal.io/server/temporaltest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestTenureMembershipLiteServer checks AT-TMP-16 for temporaltest: with
// TEMPORAL_TEST_MEMBERSHIP=tenure-gossip, a test server runs on tenure membership, which lists
// the frontend's own address as reachable, and its history ring has one member. Without the
// variable, it runs itself again with it.
func TestTenureMembershipLiteServer(t *testing.T) {
	t.Parallel()
	if _, on, _ := tenuretest.Mode(); !on {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestTenureMembershipLiteServer$", "-test.count=1", "-test.v")
		cmd.Env = append(os.Environ(), tenuretest.Env+"="+tenuretest.TenureGossip)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		require.Contains(t, string(out), "--- PASS: TestTenureMembershipLiteServer")
		return
	}
	ts := temporaltest.NewServer(temporaltest.WithT(t))
	conn, err := grpc.NewClient(ts.GetFrontendHostPort(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	resp, err := adminservice.NewAdminServiceClient(conn).DescribeCluster(t.Context(), &adminservice.DescribeClusterRequest{})
	require.NoError(t, err)
	info := resp.GetMembershipInfo()
	require.Contains(t, info.GetReachableMembers(), ts.GetFrontendHostPort(), "tenure lists every service address as reachable")
	found := false
	for _, ring := range info.GetRings() {
		if ring.GetRole() == "history" {
			found = true
			require.Equal(t, int32(1), ring.GetMemberCount())
		}
	}
	require.True(t, found, "a history ring in %v", info.GetRings())
}

// TestUnknownTestMembership checks that an unknown TEMPORAL_TEST_MEMBERSHIP fails the test
// binary at start.
func TestUnknownTestMembership(t *testing.T) {
	t.Parallel()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestUnknownTestMembership$", "-test.count=1")
	cmd.Env = append(os.Environ(), tenuretest.Env+"=zk")
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "%s", out)
	require.Equal(t, 2, exitErr.ExitCode())
	require.Contains(t, string(out), `TEMPORAL_TEST_MEMBERSHIP: unknown value "zk"`)
}
