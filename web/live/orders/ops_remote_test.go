package orders

import "testing"

func TestRemoteErrorOfNilIsNil(t *testing.T) {
	if err := remoteError(nil); err != nil {
		t.Fatalf("no command failure must give a nil error, got %#v", err)
	}
}
