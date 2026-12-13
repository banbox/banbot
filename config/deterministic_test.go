package config

import "testing"

func TestBTStrictConfigAndCLIOverride(t *testing.T) {
	cfg, err := ParseYmlConfig([]byte("bt_strict: true\n"), "")
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.BTStrict || !cfg.Clone().BTStrict {
		t.Fatal("bt_strict was not parsed or cloned")
	}

	cfg = &Config{TimeStart: "20240101"}
	if err := cfg.Apply(&LoadOptions{BTStrict: true, BTStrictSet: true}); err != nil {
		t.Fatal(err)
	}
	if !cfg.BTStrict {
		t.Fatal("command-line strict override was not applied")
	}

	cfg.BTStrict = true
	if err := cfg.Apply(&LoadOptions{BTStrictSet: true}); err != nil {
		t.Fatal(err)
	}
	if cfg.BTStrict {
		t.Fatal("explicit command-line false did not override YAML true")
	}

	cfg.BTStrict = true
	if err := cfg.Apply(&LoadOptions{}); err != nil {
		t.Fatal(err)
	}
	if !cfg.BTStrict {
		t.Fatal("omitted command-line flag overrode YAML true")
	}
}
