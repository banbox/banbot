package config

import (
	"strings"
	"testing"
)

// Free-form maps and URL userinfo have no typed field Desensitize could drop.
func TestPublicYAMLRedactsUntypedCredentials(t *testing.T) {
	c := &Config{
		Database: &DatabaseConfig{IlpAddr: "http://u:ZzSecretIlp@h:9000"},
		Markets: map[string]*MarketConfig{"m": {Universe: &UniverseConfig{Producer: "p",
			Args: map[string]interface{}{"api_key": "ZzSecretKey", "endpoint": "https://u:ZzSecretUrl@h/", "limit": 5}}}},
	}
	data, err := c.PublicYAML()
	if err != nil {
		t.Fatal(err)
	}
	if out := string(data); strings.Contains(out, "ZzSecret") || !strings.Contains(out, "limit: 5") {
		t.Fatalf("public yaml:\n%s", out)
	}
}
