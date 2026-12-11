package testcore

import (
	"fmt"
	"os"

	"go.temporal.io/server/common/membership/tenure/tenuretest"
)

// Check TEMPORAL_TEST_MEMBERSHIP once, as the test binary starts: an unknown value fails it.
func init() {
	if _, _, err := tenuretest.Mode(); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}
