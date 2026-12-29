package setup

import (
	"strings"
	"testing"
)

func TestLeavesMaskSecretsAndKeepTheirChanges(t *testing.T) {
	stored, masked, err := leaves([]byte("accounts:\n  a:\n    prod:\n      api_key: private-one\n      extra:\n        token: private-two\n        list: [private-three]\nwallet_amounts: {USDT: 1}\npairs: []\n"))
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range masked {
		if strings.Contains(value, "private") {
			t.Fatalf("%s leaks %q", key, value)
		}
	}
	if !strings.Contains(stored["/accounts/a/prod/api_key"], "private-one") || masked["/accounts/a/prod/api_key"] != Mask ||
		masked["/accounts/a/prod/extra/list/0"] != Mask || masked["/wallet_amounts/USDT"] != "1" || masked["/pairs"] != "[]" {
		t.Fatalf("stored %v masked %v", stored, masked)
	}
}
