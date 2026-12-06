package config

import (
	"strings"
	"testing"
)

func TestSignalPushDesensitizeAndString(t *testing.T) {
	c := &Config{SignalPush: &SignalPushConfig{Enable: true, Secret: "top-secret", Accounts: []string{"a"}}}
	res := c.Desensitize()
	if res.SignalPush == nil || res.SignalPush.Secret != "" || !res.SignalPush.Enable {
		t.Fatalf("desensitized: %+v", res.SignalPush)
	}
	if c.SignalPush.Secret != "top-secret" {
		t.Fatal("Desensitize mutated the original")
	}
	if strings.Contains(c.SignalPush.String(), "top-secret") {
		t.Fatal("String leaks the secret")
	}
	cl := c.Clone()
	cl.SignalPush.Accounts[0] = "b"
	if c.SignalPush.Accounts[0] != "a" {
		t.Fatal("Clone shares slices")
	}
}
