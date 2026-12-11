package tests

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/common/membership/tenure/tenuretest"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/tests/testcore"
)

// rerunWith runs this test binary again with only the test name and TEMPORAL_TEST_MEMBERSHIP set
// to value, and returns its combined output and error.
func rerunWith(t *testing.T, value, name string) ([]byte, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+name+"$", "-test.count=1", "-test.v")
	// The child runs the whole test: without the shard variables, testcore does not skip it as
	// belonging to another shard.
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "TEST_TOTAL_SHARDS=") && !strings.HasPrefix(kv, "TEST_SHARD_INDEX=") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, tenuretest.Env+"="+value)
	return cmd.CombinedOutput()
}

// TestTenureMembershipOnebox checks AT-TMP-16 and AT-TMP-13's DescribeCluster part: with
// TEMPORAL_TEST_MEMBERSHIP=tenure-gossip, every service of a onebox runs the tenure monitor,
// the history ring has one member, and admin DescribeCluster succeeds. Without the variable,
// it runs itself again with it.
func TestTenureMembershipOnebox(t *testing.T) {
	if _, on, _ := tenuretest.Mode(); !on {
		out, err := rerunWith(t, tenuretest.TenureGossip, "TestTenureMembershipOnebox")
		require.NoError(t, err, "%s", out)
		require.Contains(t, string(out), "--- PASS: TestTenureMembershipOnebox")
		return
	}
	env := testcore.NewEnv(t)
	monitors := env.GetTestCluster().Host().MembershipMonitors()
	require.NotEmpty(t, monitors)
	for _, m := range monitors {
		require.Equal(t, "*tenure.monitor", fmt.Sprintf("%T", m))
	}

	resp, err := env.AdminClient().DescribeCluster(t.Context(), &adminservice.DescribeClusterRequest{})
	require.NoError(t, err)
	info := resp.GetMembershipInfo()
	require.Contains(t, info.GetReachableMembers(), env.GetTestCluster().Host().FrontendGRPCAddress(),
		"tenure lists every service address as reachable")
	found := false
	for _, ring := range info.GetRings() {
		if ring.GetRole() == string(primitives.HistoryService) {
			found = true
			require.Equal(t, int32(1), ring.GetMemberCount())
		}
	}
	require.True(t, found, "a history ring in %v", info.GetRings())
}

// TestUnknownTestMembership checks that an unknown TEMPORAL_TEST_MEMBERSHIP fails the test
// binary at start.
func TestUnknownTestMembership(t *testing.T) {
	out, err := rerunWith(t, "zk", "TestUnknownTestMembership")
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "%s", out)
	require.Equal(t, 2, exitErr.ExitCode())
	require.Contains(t, string(out), `TEMPORAL_TEST_MEMBERSHIP: unknown value "zk"`)
	require.NotContains(t, string(out), "=== RUN")
}
