package credential

import (
	"testing"

	"golang.org/x/crypto/bcrypt"
)

func TestWeakPassword(t *testing.T) {
	hash := func(s string) string {
		raw, err := bcrypt.GenerateFromPassword([]byte(s), bcrypt.MinCost)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	for _, c := range []struct{ plain, hash, want string }{
		{"", "", PasswordIsEmpty},
		{"123", "", PasswordIsTemplate},
		{"", hash("123"), PasswordIsTemplate},
		{"Operator-Name", "", "equals the user name"},
		{"", hash("operator-name"), "equals the user name"},
		{"abcdefghijk", "", "is shorter than 12 characters"},
		{"abcdefghijkl", "", ""},
		{"123", hash(GeneratePassword()), ""},
	} {
		if got := WeakPassword("operator-name", c.plain, c.hash); got != c.want {
			t.Errorf("%q/%q: %q, want %q", c.plain, c.hash, got, c.want)
		}
	}
	if a, b := GeneratePassword(), GeneratePassword(); a == b || len(a) < 16 {
		t.Errorf("generated %d characters, repeated %v", len(a), a == b)
	}
}
