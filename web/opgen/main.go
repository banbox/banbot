// Command opgen writes the TypeScript types of the web operations (web/op) to
// web/ui/src/lib/api.gen.ts. Run it with `go generate ./web/opgen` after changing an operation;
// TestGeneratedTypesAreCurrent fails while the checked-in file is stale.
package main

//go:generate go run . -out ../ui/src/lib/api.gen.ts

import (
	"flag"
	"fmt"
	"os"

	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/live"
	"github.com/banbox/banbot/web/op"
)

// render returns the generated TypeScript file.
func render() string {
	return op.TypeScript(
		op.Section{Name: "dev", Mounts: dev.OpMounts()},
		op.Section{Name: "live", Mounts: live.OpMounts()},
	)
}

func main() {
	out := flag.String("out", "", "file to write; empty prints to stdout")
	flag.Parse()
	text := render()
	if *out == "" {
		fmt.Print(text)
		return
	}
	if err := os.WriteFile(*out, []byte(text), 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
