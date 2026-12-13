package catalogtest

import (
	"testing"
)

func EnsureQDBPool(t *testing.T) {
	t.Helper()
	openIntegrationQdb(t)
}
