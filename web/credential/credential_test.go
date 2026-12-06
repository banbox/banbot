package credential

import (
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

func TestGenerators(t *testing.T) {
	a, b := GenerateAccessKey(), GenerateAccessKey()
	if a == b || !strings.HasPrefix(a, "bbk_") || len(a) < 4+32 {
		t.Fatalf("bad access key %q", a)
	}
	s := GenerateJWTSecret()
	if len(s) < 43 || s == GenerateJWTSecret() {
		t.Fatalf("bad jwt secret %q", s)
	}
}

func TestHashPassword(t *testing.T) {
	h, err := HashPassword("pass-word")
	if err != nil {
		t.Fatal(err)
	}
	if cost, _ := bcrypt.Cost([]byte(h)); cost < 12 {
		t.Fatalf("cost %d", cost)
	}
	if bcrypt.CompareHashAndPassword([]byte(h), []byte("pass-word")) != nil {
		t.Fatal("hash mismatch")
	}
	if _, err := HashPassword(""); err == nil {
		t.Fatal("empty accepted")
	}
	if _, err := HashPassword(strings.Repeat("x", 73)); err == nil {
		t.Fatal("long accepted")
	}
}
