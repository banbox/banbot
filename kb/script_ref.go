package kb

import (
	"fmt"
	"strings"

	"github.com/banbox/banbot/script"
)

// scriptRefMarker is replaced by the API reference generated from script.Specs
// so the slot contracts in the script topic cannot drift from the engine.
const scriptRefMarker = "<!-- script-api-ref -->"

func scriptAPIRef(lang string) string {
	specs := script.Specs()
	var b strings.Builder
	head := "| Slot | Entry | Capability ceiling | Default timeout | Pure |\n|---|---|---|---|---|\n"
	if lang == LangCN {
		head = "| 槽位 | 入口函数 | 能力上限 | 默认超时 | 纯函数 |\n|---|---|---|---|---|\n"
	}
	b.WriteString(head)
	for _, s := range specs {
		caps := make([]string, len(s.Allowed))
		for i, c := range s.Allowed {
			caps[i] = string(c)
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | %s | %s | %v |\n", s.Slot, s.Entry, strings.Join(caps, ", "), s.Timeout, s.Pure)
	}
	// The ctx description is shared by every slot; print it once.
	common := specs[0].InputDoc
	for _, s := range specs[1:] {
		n := 0
		for n < len(common) && n < len(s.InputDoc) && common[n] == s.InputDoc[n] {
			n++
		}
		common = common[:n]
	}
	if i := strings.LastIndex(common, "\n"); i >= 0 {
		common = common[:i+1]
	} else {
		common = ""
	}
	b.WriteString("\n```text\n" + strings.TrimSpace(common) + "\n```\n")
	for _, s := range specs {
		fmt.Fprintf(&b, "\n#### `%s`\n\n```text\n%s\n\n%s\n```\n", s.Slot, strings.TrimSpace(strings.TrimPrefix(s.InputDoc, common)), strings.TrimSpace(s.OutputDoc))
	}
	return b.String()
}
