// Command opgen writes the TypeScript types of the web operations (web/op) to
// web/ui/src/lib/api.gen.ts. Run it with `go generate ./web/opgen` after changing an operation;
// TestGeneratedTypesAreCurrent fails while the checked-in file is stale.
package main

//go:generate go run . -out ../ui/src/lib/api.gen.ts -ws-out ../ui/src/lib/ws.gen.ts

import (
	"flag"
	"fmt"
	"os"

	"github.com/banbox/banbot/web/base"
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

// renderWs returns the generated WebSocket frame types.
func renderWs() string {
	return op.TypeScriptTopics(
		op.TopicSection{Name: "dev", Topics: append(dev.WsTopics(), base.WsTopics()...)},
		op.TopicSection{Name: "live", Topics: append(live.WsTopics(), base.WsTopics()...)},
	)
}

func main() {
	out := flag.String("out", "", "operation types file to write; empty prints to stdout")
	wsOut := flag.String("ws-out", "", "WebSocket frame types file to write; empty skips")
	flag.Parse()
	text := render()
	if *out == "" {
		fmt.Print(text)
		return
	}
	for path, content := range map[string]string{*out: text, *wsOut: renderWs()} {
		if path == "" {
			continue
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}
